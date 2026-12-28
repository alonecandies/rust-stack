// Config layer: configuration loading

use serde::Deserialize;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;

/// HS256 needs a key of at least 256 bits (RFC 7518, section 3.2).
const MIN_JWT_SECRET_BYTES: usize = 32;

// Not `Debug`: this holds secrets, and they must not end up in a log.
#[derive(Deserialize, Clone)]
pub struct AppConfig {
    pub database_url: String,
    pub redis_url: String,
    pub kafka_brokers: String,
    pub jwt_secret: String,
    /// Development only: adds `/auth/token`, which signs any claims for any caller.
    #[serde(default)]
    pub dev_token_endpoint: bool,
    /// Who can reach both servers: `127.0.0.1` is this machine only, `0.0.0.0` is the whole network.
    #[serde(default = "this_machine_only")]
    pub bind_address: IpAddr,
}

fn this_machine_only() -> IpAddr {
    Ipv4Addr::LOCALHOST.into()
}

impl AppConfig {
    pub fn from_env() -> Result<Self, config::ConfigError> {
        load_dotenv(Path::new(".env"))?;
        Self::from_source(config::Environment::default())
    }

    fn from_source(source: config::Environment) -> Result<Self, config::ConfigError> {
        let cfg = config::Config::builder().add_source(source).build()?;
        let cfg: Self = cfg.try_deserialize()?;
        if cfg.jwt_secret.trim().len() < MIN_JWT_SECRET_BYTES {
            return Err(config::ConfigError::Message(format!(
                "JWT_SECRET must be at least {MIN_JWT_SECRET_BYTES} bytes long, for example the output of `openssl rand -hex 32`"
            )));
        }
        Ok(cfg)
    }
}

/// Having no `.env` is fine. `dotenv()` would then take one from a folder further up, which may belong to another program.
/// The line of any other error is not shown, since it may hold a secret.
fn load_dotenv(path: &Path) -> Result<(), config::ConfigError> {
    let reason = match dotenv::from_path(path) {
        Ok(_) => return Ok(()),
        Err(e) if e.not_found() => return Ok(()),
        Err(dotenv::Error::LineParse(..)) => {
            "a line is not NAME=value (a value with spaces needs quotes)".to_string()
        }
        Err(e) => e.to_string(),
    };
    Err(config::ConfigError::Message(format!("cannot read .env: {reason}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(vars: &[(&str, &str)]) -> Result<AppConfig, String> {
        let required = [
            ("DATABASE_URL", "mysql://db/app"),
            ("REDIS_URL", "redis://cache"),
            ("KAFKA_BROKERS", "kafka:9092"),
        ];
        let vars = required.iter().chain(vars);
        let vars = vars.map(|(k, v)| (k.to_string(), v.to_string()));
        let source = config::Environment::default().source(Some(vars.collect()));
        AppConfig::from_source(source).map_err(|e| e.to_string())
    }

    #[test]
    fn refuses_to_start_without_a_real_jwt_secret() {
        assert!(load(&[]).is_err(), "unset");
        for secret in ["", "your_jwt_secret", &"x".repeat(31), &" ".repeat(40)] {
            let loaded = load(&[("JWT_SECRET", secret)]);
            assert!(loaded.is_err(), "accepted {secret:?}");
        }
        assert!(load(&[("JWT_SECRET", &"x".repeat(32))]).is_ok());
    }

    #[test]
    fn development_token_endpoint_is_off_unless_asked_for() {
        let secret = ("JWT_SECRET", "a-secret-of-32-bytes-for-tests-1");
        let flag = |vars: &[_]| load(vars).map(|cfg| cfg.dev_token_endpoint);
        assert_eq!(flag(&[secret]), Ok(false));
        assert_eq!(flag(&[secret, ("DEV_TOKEN_ENDPOINT", "true")]), Ok(true));
        assert!(flag(&[secret, ("DEV_TOKEN_ENDPOINT", "")]).is_err());
    }

    /// The examples have no login, so other machines must not reach them unless somebody asks for that.
    #[test]
    fn listens_on_this_machine_only_unless_asked_for_more() {
        let secret = ("JWT_SECRET", "a-secret-of-32-bytes-for-tests-1");
        let address = |vars: &[_]| load(vars).map(|cfg| cfg.bind_address.to_string());
        assert_eq!(address(&[secret]).as_deref(), Ok("127.0.0.1"));
        for open in ["0.0.0.0", "::"] {
            let asked_for = address(&[secret, ("BIND_ADDRESS", open)]);
            assert_eq!(asked_for.as_deref(), Ok(open));
        }
        for wrong in ["", "localhost", "0.0.0.0:3000"] {
            let refused = address(&[secret, ("BIND_ADDRESS", wrong)]);
            assert!(refused.is_err(), "accepted {wrong:?}");
        }
    }

    #[test]
    fn only_a_missing_env_file_is_fine() {
        assert!(load_dotenv(Path::new("/no/such/file/.env")).is_ok());

        let path = std::env::temp_dir().join(format!("rust-stack-test-{}.env", std::process::id()));
        std::fs::write(&path, "JWT_SECRET=correct horse battery staple").unwrap();
        let loaded = load_dotenv(&path);
        std::fs::remove_file(&path).unwrap();
        let refused = loaded.expect_err("ignored a line that it cannot read");
        let refused = refused.to_string();
        assert!(refused.contains(".env"), "{refused}");
        assert!(!refused.contains("horse"), "shows the secret: {refused}");
    }

    /// Whoever copies `.env.example` and changes nothing must not get a service with a secret that everybody knows.
    #[test]
    fn env_example_is_safe_as_it_is() {
        let example = include_str!("../../.env.example").lines();
        let example = example.filter(|line| !line.starts_with('#'));
        let mut vars: Vec<_> = example.filter_map(|line| line.split_once('=')).collect();
        let refused = load(&vars).err().expect("started with the example secret");
        assert!(refused.contains("JWT_SECRET must be"), "{refused}");

        vars.push(("JWT_SECRET", "a-secret-of-32-bytes-for-tests-1"));
        let endpoint = load(&vars).map(|cfg| cfg.dev_token_endpoint);
        assert_eq!(endpoint, Ok(false));
    }
}
