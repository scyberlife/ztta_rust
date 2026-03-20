use dotenvy::dotenv;
use serde::Deserialize;
use std::env;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub tg_bot: TgBot,
    pub db: DbConfig,
    pub misc: Miscellaneous,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgBot {
    pub token: String,
    pub admin_ids: Vec<i64>,
    pub use_redis: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DbConfig {
    pub host: String,
    pub password: String,
    pub user: String,
    pub database: String,
    pub redis: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Miscellaneous {
    pub snabgroup: i64,
    pub snabgroup_new_topic: i64,      // ID темы для новых заявок
    pub snabgroup_done_topic: i64,     // ID темы для выполненных заявок
    pub doc_folder: String,
    pub log_file: String,
}

pub fn load_config() -> Config {
    dotenv().ok();

    let token = env::var("BOT_TOKEN").expect("BOT_TOKEN должен быть установлен");
    let admin_ids_str = env::var("ADMINS").expect("ADMINS должен быть установлен");
    let admin_ids = admin_ids_str
        .split(',')
        .map(|id| id.trim().parse::<i64>().expect("ADMIN ID должен быть числом"))
        .collect();
    let use_redis = env::var("USE_REDIS")
        .expect("USE_REDIS должен быть установлен")
        .parse()
        .expect("USE_REDIS должен быть логическим значением");

    let host = env::var("DB_HOST").expect("DB_HOST должен быть установлен");
    let password = env::var("DB_PASSWD").expect("DB_PASSWD должен быть установлен");
    let user = env::var("DB_USER").expect("DB_USER должен быть установлен");
    let database = env::var("DB_NAME").expect("DB_NAME должен быть установлен");
    let redis = env::var("RE_HOST").expect("RE_HOST должен быть установлен");

    let doc_folder = env::var("DOC_FOLDER").expect("DOC_FOLDER должен быть установлен");
    let snabgroup = env::var("ID_SNAB")
        .expect("ID_SNAB должен быть установлен")
        .parse()
        .expect("ID_SNAB должен быть числом");
    let log_file = env::var("LOG_FILE").expect("LOG_FILE должен быть установлен");

    let snabgroup_new_topic = env::var("SNABGROUP_NEW_TOPIC")
        .unwrap_or_else(|_| "3".to_string())
        .parse()
        .expect("SNABGROUP_NEW_TOPIC должен быть числом");

    let snabgroup_done_topic = env::var("SNABGROUP_DONE_TOPIC")
        .unwrap_or_else(|_| "17".to_string())
        .parse()
        .expect("SNABGROUP_DONE_TOPIC должен быть числом");

    Config {
        tg_bot: TgBot {
            token,
            admin_ids,
            use_redis,
        },
        db: DbConfig {
            host,
            password,
            user,
            database,
            redis,
        },
        misc: Miscellaneous {
            snabgroup,
            snabgroup_new_topic,
            snabgroup_done_topic,
            doc_folder,
            log_file,
        },
    }
}