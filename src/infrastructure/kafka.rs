use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::consumer::{StreamConsumer, Consumer, CommitMode};
use rdkafka::ClientConfig;
use rdkafka::Message; // Import for payload_view
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use crate::application::MessageQueue;
use futures_util::{FutureExt, StreamExt};
use async_trait::async_trait;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::{timeout_at, Instant};

/// How long a request may take. Joining the consumer group can already take three seconds.
const CONSUME_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_MESSAGES: usize = 5;

pub fn create_kafka_producer(brokers: &str) -> FutureProducer {
    ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("message.timeout.ms", "5000") // the default is five minutes
        .create()
        .expect("Producer creation error")
}

pub fn create_kafka_consumer(brokers: &str, group_id: &str) -> StreamConsumer {
    ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group_id)
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.offset.store", "false") // `consume` stores them
        .set("enable.partition.eof", "true") // tells `consume` that it has read everything
        // Requests to other instances wait until an instance without requests has left the group.
        .set("session.timeout.ms", "6000")
        .set("max.poll.interval.ms", "6000")
        .create()
        .expect("Consumer creation error")
}

pub struct KafkaMessageQueue {
    pub producer: FutureProducer,
    /// Has one subscription, so it serves one request at a time.
    pub consumer: Mutex<StreamConsumer>,
    consume_timeout: Duration,
}

impl KafkaMessageQueue {
    pub fn new(producer: FutureProducer, consumer: StreamConsumer) -> Self {
        Self { producer, consumer: Mutex::new(consumer), consume_timeout: CONSUME_TIMEOUT }
    }
}

#[async_trait]
impl MessageQueue for KafkaMessageQueue {
    async fn produce(&self, topic: &str, payload: &str) -> Result<(), String> {
        check_topic(topic)?;
        self.producer
            .send(FutureRecord::to(topic).payload(payload).key(&()), Duration::from_secs(5))
            .await
            .map_err(|(e, _)| e.to_string())?;
        Ok(())
    }
    /// Returns up to five of the waiting messages. An empty answer means that the topic was read to its end and has no new ones.
    async fn consume(&self, topic: &str) -> Result<Vec<String>, String> {
        check_topic(topic)?;
        let deadline = Instant::now() + self.consume_timeout;
        let Ok(consumer) = timeout_at(deadline, self.consumer.lock()).await else {
            return Err("other requests took all the time".to_string());
        };
        consumer.subscribe(&[topic]).map_err(|e| e.to_string())?;
        let mut stream = consumer.stream();
        // Errors that came while nobody asked. No message can be among them: the group has not been joined yet.
        while stream.next().now_or_never().is_some() {}

        let mut messages = Vec::new();
        let mut offsets: HashMap<i32, i64> = HashMap::new();
        let mut read_to_end = HashSet::new();
        let mut complete = false;
        let mut problem = format!("topic {topic:?} could not be read in time");
        while !complete && Instant::now() < deadline {
            // When the time is up, answer with the messages that came until then.
            let Ok(Some(next)) = timeout_at(deadline, stream.next()).await else {
                break;
            };
            match next {
                // When another instance joins the group, Kafka sends the messages of this answer once more.
                Ok(m) if m.topic() == topic && offsets.get(&m.partition()) < Some(&m.offset()) => {
                    offsets.insert(m.partition(), m.offset());
                    match m.payload_view::<str>() {
                        Some(Ok(payload)) => messages.push(payload.to_string()),
                        Some(Err(_)) => tracing::warn!("Left out a message of {:?} that is not UTF-8: partition {}, offset {}", topic, m.partition(), m.offset()),
                        None => {}
                    }
                    complete = messages.len() == MAX_MESSAGES;
                }
                Ok(_) => {}
                Err(KafkaError::PartitionEOF(partition)) => {
                    let assigned = consumer.assignment().map_err(|e| e.to_string())?;
                    let assigned = assigned.elements_for_topic(topic);
                    // Without an assignment this is still about the topic of the request before.
                    if !assigned.is_empty() {
                        read_to_end.insert(partition);
                        complete = assigned.iter().all(|p| read_to_end.contains(&p.partition()));
                    }
                }
                // Normal after six seconds without a request: `subscribe` has just joined the group again.
                Err(KafkaError::MessageConsumption(RDKafkaErrorCode::PollExceeded)) => {}
                Err(e) => {
                    tracing::warn!("Kafka consumer: {}", e);
                    problem = e.to_string();
                    if !is_connection_error(&e) {
                        break;
                    }
                }
            }
        }

        // Not before the answer is complete: the messages of a request whose client went away are for the next one.
        for (partition, offset) in offsets {
            // At once: the automatic commit comes up to five seconds later, and not at all when another instance joins in that time.
            let stored = consumer.store_offset(topic, partition, offset);
            if let Err(e) = stored.and_then(|()| consumer.commit_consumer_state(CommitMode::Async)) {
                tracing::warn!("Kafka will deliver these messages again: {}", e);
            }
        }
        if messages.is_empty() && !complete {
            return Err(problem);
        }
        Ok(messages)
    }
}

/// Kafka's own rule. rdkafka panics on a name with a NUL and takes one that starts with `^` for a pattern.
fn check_topic(topic: &str) -> Result<(), String> {
    let allowed = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
    if topic.is_empty() || !topic.chars().all(allowed) {
        return Err(format!("{topic:?} is not a valid topic name"));
    }
    Ok(())
}

/// The client recovers from these by itself.
fn is_connection_error(error: &KafkaError) -> bool {
    use RDKafkaErrorCode::{AllBrokersDown, BrokerTransportFailure, OperationTimedOut, Resolve};
    matches!(
        error,
        KafkaError::MessageConsumption(BrokerTransportFailure | AllBrokersDown | Resolve | OperationTimedOut)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::mocking::{MockCluster, MockCoordinator};
    use rdkafka::producer::DefaultProducerContext;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    use tokio::time::{sleep, timeout};

    /// A broker with the topics `a` and `b`. They have one partition each, so that the order of the messages is certain.
    fn cluster() -> MockCluster<'static, DefaultProducerContext> {
        let cluster = MockCluster::new(1).unwrap();
        for topic in ["a", "b"] {
            cluster.create_topic(topic, 1, 1).unwrap();
        }
        cluster
    }

    fn queue(brokers: &str, consume_timeout: Duration) -> KafkaMessageQueue {
        let consumer = create_kafka_consumer(brokers, "test-group");
        KafkaMessageQueue { consume_timeout, ..KafkaMessageQueue::new(create_kafka_producer(brokers), consumer) }
    }

    /// Enough time for a request that ends early, because five messages are waiting or it gets to the end of the topic.
    const LONG: Duration = Duration::from_secs(30);

    async fn produce(mq: &KafkaMessageQueue, topic: &str, count: usize) -> Vec<String> {
        let messages: Vec<_> = (1..=count).map(|n| format!("{topic}{n}")).collect();
        for message in &messages {
            mq.produce(topic, message).await.unwrap();
        }
        messages
    }

    /// The broker hands out so many messages, one at a time, and refuses all further requests for messages. So nobody gets to the
    /// end of a topic, until `clear_request_errors`.
    fn hand_out(cluster: &MockCluster<'static, DefaultProducerContext>, count: usize) {
        let mut answers = vec![RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR; count];
        answers.extend([RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION; 1000]);
        cluster.request_errors(RDKafkaApiKey::Fetch, &answers);
    }

    async fn restart(cluster: &MockCluster<'static, DefaultProducerContext>) {
        cluster.broker_down(-1).unwrap();
        sleep(Duration::from_secs(1)).await;
        cluster.broker_up(-1).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn consume_answers_as_soon_as_it_has_read_everything() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), LONG);
        let a = produce(&mq, "a", 2).await;
        for waiting in [a, vec![], vec![]] {
            let answer = timeout(LONG / 2, mq.consume("a")).await;
            assert_eq!(answer.expect("no answer"), Ok(waiting));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn consume_works_after_a_long_time_without_requests() {
        let cluster = MockCluster::new(1).unwrap();
        let mq = queue(&cluster.bootstrap_servers(), LONG);
        for text in ["before", "after"] {
            for _ in 0..5 {
                mq.produce("greetings", text).await.unwrap();
            }
            assert_eq!(mq.consume("greetings").await, Ok(vec![text.to_string(); 5]));
            sleep(Duration::from_secs(8)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_instance_goes_on_where_another_one_has_stopped() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), LONG);
        let other = queue(&cluster.bootstrap_servers(), LONG);
        let a = produce(&mq, "a", 7).await;
        assert_eq!(mq.consume("a").await, Ok(a[..5].to_vec()));
        assert_eq!(other.consume("a").await, Ok(a[5..].to_vec()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn too_little_time_to_join_the_group_is_an_error() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), Duration::from_millis(100));
        produce(&mq, "a", 5).await;
        let answer = mq.consume("a").await;
        assert!(answer.is_err(), "{answer:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_topic_that_was_read_to_its_end_is_empty() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), Duration::from_secs(8));
        let a = produce(&mq, "a", 5).await;
        hand_out(&cluster, 0);
        let answer = mq.consume("a").await;
        assert!(answer.is_err(), "{answer:?}");

        cluster.clear_request_errors(RDKafkaApiKey::Fetch);
        assert_eq!(mq.consume("a").await, Ok(a));
        assert_eq!(mq.consume("b").await, Ok(vec![]));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_end_of_a_partition_counts_although_a_connection_breaks_after_it() {
        // The first broker looks after the group and one partition, the second one only after the other partition.
        let cluster = MockCluster::new(2).unwrap();
        cluster.coordinator(MockCoordinator::Group("test-group".to_string()), 1).unwrap();
        cluster.create_topic("a", 2, 1).unwrap();
        cluster.partition_leader("a", 0, Some(1)).unwrap();
        cluster.partition_leader("a", 1, Some(2)).unwrap();
        let mq = queue(&cluster.bootstrap_servers(), LONG / 2);
        let (answer, ()) = tokio::join!(mq.consume("a"), async {
            cluster.broker_round_trip_time(2, LONG).unwrap(); // so the end of its partition is not known yet
            sleep(Duration::from_secs(6)).await;
            cluster.broker_down(2).unwrap();
            cluster.broker_round_trip_time(2, Duration::ZERO).unwrap();
            sleep(Duration::from_secs(1)).await;
            cluster.broker_up(2).unwrap();
        });
        assert_eq!(answer, Ok(vec![]));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_requests_at_the_same_time_get_the_messages_of_their_own_topic() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), LONG);
        let a = produce(&mq, "a", 5).await;
        let b = produce(&mq, "b", 5).await;
        let answers = tokio::join!(mq.consume("a"), mq.consume("b"));
        assert_eq!(answers, (Ok(a), Ok(b)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn waiting_for_other_requests_is_part_of_the_time() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), Duration::from_secs(5));
        produce(&mq, "a", 1).await;
        hand_out(&cluster, 0); // so the first request takes all the time that it has
        let answers = async { tokio::join!(mq.consume("a"), mq.consume("a"), mq.consume("a")) };
        let answers = timeout(Duration::from_secs(8), answers).await;
        let answers: [_; 3] = answers.expect("no answer").into();
        assert!(answers.iter().all(Result::is_err), "{answers:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn more_than_five_messages_wait_for_the_next_request() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), LONG);
        let a = produce(&mq, "a", 10).await;
        let b = produce(&mq, "b", 5).await;
        assert_eq!(mq.consume("a").await, Ok(a[..5].to_vec()));
        assert_eq!(mq.consume("b").await, Ok(b));
        assert_eq!(mq.consume("a").await, Ok(a[5..].to_vec()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn consume_works_after_a_restart_of_kafka() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), LONG);
        let a = produce(&mq, "a", 5).await;
        let b = produce(&mq, "b", 5).await;
        assert_eq!(mq.consume("a").await, Ok(a));
        restart(&cluster).await;
        assert_eq!(mq.consume("b").await, Ok(b));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_waiting_request_survives_a_restart_of_kafka() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), LONG);
        let a = produce(&mq, "a", 5).await;
        hand_out(&cluster, 2);
        let (answer, ()) = tokio::join!(mq.consume("a"), async {
            sleep(Duration::from_secs(5)).await; // by now it has two and waits for more
            restart(&cluster).await;
            cluster.clear_request_errors(RDKafkaApiKey::Fetch);
        });
        assert_eq!(answer, Ok(a));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_error_after_some_messages_does_not_lose_them() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), LONG);
        let a = produce(&mq, "a", 3).await;
        let fine = RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR;
        let refused = RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED;
        cluster.request_errors(RDKafkaApiKey::Fetch, &[fine, fine, refused]);
        assert_eq!(mq.consume("a").await, Ok(a[..2].to_vec()));
        assert_eq!(mq.consume("a").await, Ok(a[2..].to_vec()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_has_no_message_twice_when_another_instance_joins_the_group() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), LONG);
        let a = produce(&mq, "a", 5).await;
        hand_out(&cluster, 2);
        let (answer, ()) = tokio::join!(mq.consume("a"), async {
            sleep(Duration::from_secs(5)).await; // by now it has two and waits for more
            let other = create_kafka_consumer(&cluster.bootstrap_servers(), "test-group");
            other.subscribe(&["b"]).unwrap();
            while other.assignment().unwrap().count() == 0 {
                let _ = timeout(Duration::from_millis(100), other.recv()).await;
            }
            cluster.clear_request_errors(RDKafkaApiKey::Fetch);
        });
        assert_eq!(answer, Ok(a));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_that_goes_away_loses_no_messages() {
        let cluster = cluster();
        let mq = queue(&cluster.bootstrap_servers(), LONG);
        let a = produce(&mq, "a", 5).await;
        hand_out(&cluster, 4);
        // By then it has four and waits for the fifth.
        let gone = timeout(Duration::from_secs(5), mq.consume("a")).await;
        assert!(gone.is_err(), "{gone:?}");
        cluster.clear_request_errors(RDKafkaApiKey::Fetch);
        assert_eq!(mq.consume("a").await, Ok(a));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_name_that_kafka_does_not_allow_is_an_error() {
        let mq = queue("127.0.0.1:1", Duration::from_millis(100));
        for name in ["", "\0", "^a", "a b"] {
            let refused = Err(format!("{name:?} is not a valid topic name"));
            assert_eq!(mq.produce(name, "hello").await, refused);
            assert_eq!(mq.consume(name).await.map(|_| ()), refused);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn produce_fails_when_the_broker_is_down() {
        let mq = queue("127.0.0.1:1", CONSUME_TIMEOUT);
        let answer = timeout(Duration::from_secs(30), mq.produce("greetings", "hello")).await;
        assert!(answer.expect("no answer").is_err());
    }
}
