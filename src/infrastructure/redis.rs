use redis::aio::MultiplexedConnection;
use redis::{Client as RedisClient, Cmd, FromRedisValue, RedisError};
use crate::application::CacheRepository;
use async_trait::async_trait;
use futures_util::future::{BoxFuture, FutureExt, Shared};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const ANSWER_TIMEOUT: Duration = Duration::from_secs(3);
/// Shorter than the time for an answer: then a Redis that accepts connections but says nothing counts as down.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// A connection or the attempt to get one. All requests share it, and none of them waits for the answer to another.
type Connection = Shared<BoxFuture<'static, Result<MultiplexedConnection, Arc<RedisError>>>>;

pub struct RedisCacheRepository {
    client: RedisClient,
    connection: Mutex<Connection>,
}

impl RedisCacheRepository {
    /// Fails if Redis cannot be reached.
    pub async fn connect(redis_url: &str) -> Result<Self, String> {
        let client = RedisClient::open(redis_url).map_err(|e| e.to_string())?;
        let connection = new_connection(client.clone());
        connection.clone().await.map_err(|e| e.to_string())?;
        Ok(Self { client, connection: Mutex::new(connection) })
    }

    async fn run<T: FromRedisValue>(&self, command: Cmd) -> Result<T, String> {
        let mut answer = self.ask(&command).await;
        // After a restart of Redis the first request only finds out that the connection is gone. GET and SET may run twice.
        if matches!(&answer, Err(e) if e.is_io_error()) {
            answer = self.ask(&command).await;
        }
        answer.map_err(|e| e.to_string())
    }

    async fn ask<T: FromRedisValue>(&self, command: &Cmd) -> Result<T, Arc<RedisError>> {
        let connection = self.connection.lock().unwrap().clone();
        let answer = match connection.clone().await {
            Ok(mut redis) => command.query_async(&mut redis).await.map_err(Arc::new),
            Err(e) => Err(e),
        };
        // No answer in time counts as well: when its machine disappears, Redis does not close the connection.
        if matches!(&answer, Err(e) if e.is_io_error()) {
            let mut current = self.connection.lock().unwrap();
            // Unless another request has already done it
            if current.ptr_eq(&connection) {
                *current = new_connection(self.client.clone());
            }
        }
        answer
    }
}

/// Connects when the first request waits for it.
fn new_connection(client: RedisClient) -> Connection {
    let connect = async move {
        let connection = client.get_multiplexed_async_connection_with_timeouts(ANSWER_TIMEOUT, CONNECT_TIMEOUT).await;
        connection.map_err(Arc::new)
    };
    connect.boxed().shared()
}

#[async_trait]
impl CacheRepository for RedisCacheRepository {
    async fn set(&self, key: &str, value: &str) -> Result<(), String> {
        self.run(Cmd::set(key, value)).await
    }
    async fn get(&self, key: &str) -> Result<Option<String>, String> {
        self.run(Cmd::get(key)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::future::join_all;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    const LIMIT: Duration = Duration::from_secs(15);
    /// For a connection on which Redis never says a word
    const SILENT: usize = 0;

    /// A small Redis in which `color` is `red`. A connection waits until so many requests have come, answers all of them and is
    /// closed. The first number is for the first connection, the last one for all that follow.
    async fn fake_redis(requests: &'static [usize]) -> RedisCacheRepository {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut numbers = requests.iter().chain(std::iter::repeat(requests.last().unwrap()));
            while let Ok((mut socket, _)) = listener.accept().await {
                let requests = *numbers.next().unwrap();
                tokio::spawn(async move {
                    let (read, mut write) = socket.split();
                    let mut words = BufReader::new(read).lines();
                    let mut asked = 0;
                    while let Ok(Some(word)) = words.next_line().await {
                        if word == "SETINFO" && requests != SILENT {
                            write.write_all(b"+OK\r\n").await.unwrap(); // part of connecting
                        } else if word == "color" {
                            asked += 1;
                            if asked == requests {
                                let answers = "$3\r\nred\r\n".repeat(requests);
                                write.write_all(answers.as_bytes()).await.unwrap();
                                break;
                            }
                        }
                    }
                });
            }
        });
        RedisCacheRepository::connect(&url).await.unwrap()
    }

    fn red() -> Result<Option<String>, String> {
        Ok(Some("red".to_string()))
    }

    #[tokio::test]
    async fn works_again_after_redis_has_closed_the_connection() {
        let cache = fake_redis(&[1]).await;
        for _ in 0..3 {
            assert_eq!(cache.get("color").await, red());
        }
    }

    #[tokio::test]
    async fn works_again_after_redis_has_disappeared_without_closing_the_connection() {
        let cache = fake_redis(&[usize::MAX, 1]).await;
        let _ = cache.get("color").await; // finds out that nobody answers
        let answer = timeout(LIMIT, cache.get("color")).await;
        assert_eq!(answer.expect("no answer"), red());
    }

    #[tokio::test]
    async fn works_again_after_connecting_has_failed() {
        let cache = fake_redis(&[1, SILENT, 1]).await;
        assert_eq!(cache.get("color").await, red());
        assert!(cache.get("color").await.is_err());
        assert_eq!(cache.get("color").await, red());
    }

    #[tokio::test]
    async fn a_redis_that_does_not_answer_is_an_error() {
        let cache = fake_redis(&[usize::MAX]).await;
        let answer = timeout(LIMIT, cache.get("color")).await;
        assert!(answer.expect("no answer").is_err());
    }

    #[tokio::test]
    async fn a_request_does_not_wait_for_the_answer_to_another() {
        let cache = fake_redis(&[2]).await;
        let both = async { tokio::join!(cache.get("color"), cache.get("color")) };
        let answers = timeout(LIMIT, both).await.expect("no answer");
        assert_eq!(answers, (red(), red()));
    }

    #[tokio::test]
    async fn requests_do_not_queue_up_while_redis_is_away() {
        let cache = fake_redis(&[1, SILENT]).await;
        assert_eq!(cache.get("color").await, red());
        let answers = timeout(LIMIT, join_all((0..50).map(|_| cache.get("color")))).await;
        assert!(answers.expect("no answer").iter().all(Result::is_err));
    }

    #[tokio::test]
    async fn the_start_fails_soon_without_redis() {
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap(); // lets clients connect, but says nothing
        let nobody = "redis://127.0.0.1:1".to_string();
        for url in [nobody, format!("redis://{}", silent.local_addr().unwrap())] {
            let cache = timeout(LIMIT, RedisCacheRepository::connect(&url)).await;
            assert!(cache.expect("still connecting").is_err(), "{url}");
        }
    }
}
