use sqlx::{mysql::{MySqlPool, MySqlPoolOptions}, Row, FromRow};
use anyhow::Result;

#[derive(Debug, FromRow)]
pub struct User {
    pub tg_id: i64,
    pub name: String,
    pub role: Option<String>,
    pub setting: Option<String>,
}

#[derive(Debug, FromRow)]
pub struct Docs {
    pub id: i64,
    pub r#type: String,
    pub num: Option<String>,
    pub author: String,
    pub createdate: Option<i64>,
    pub tgid: Option<String>,
    pub status: String,
    pub signuser: Option<String>,
    pub signdate: Option<i64>,
    pub filename: String,
    pub msgid: Option<i64>,
    pub prinuser: Option<String>,
    pub msgid2: Option<i64>,
    pub msgid3: Option<i64>,
    pub msgid4: Option<i64>,
    pub cont: Option<String>,
}

pub async fn create_connection_pool(database_url: &str) -> Result<MySqlPool> {
    let pool = MySqlPoolOptions::new()
        .max_connections(10)
        .min_connections(2)
        .max_lifetime(Some(std::time::Duration::from_secs(1800)))
        .idle_timeout(Some(std::time::Duration::from_secs(600)))
        .connect(database_url)
        .await?;

    // Инициализация базы данных
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS `1c_users` (
            `tg_id` BIGINT NOT NULL PRIMARY KEY,
            `name` VARCHAR(255) NOT NULL,
            `role` VARCHAR(255),
            `setting` VARCHAR(255)
        )
        "#
    )
        .execute(&pool)
        .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS `sign_docs` (
            `id` INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
            `type` VARCHAR(30) NOT NULL,
            `num` VARCHAR(30),
            `author` VARCHAR(30) NOT NULL,
            `createdate` INT,
            `tgid` VARCHAR(15),
            `status` VARCHAR(30) NOT NULL,
            `signuser` VARCHAR(30),
            `signdate` INT,
            `filename` VARCHAR(255) NOT NULL,
            `msgid` BIGINT,
            `prinuser` VARCHAR(30),
            `msgid2` BIGINT,
            `msgid3` BIGINT,
            `msgid4` BIGINT
        )
        "#
    )
        .execute(&pool)
        .await?;

    Ok(pool)
}

pub async fn find_user(pool: &MySqlPool, user_id: i64) -> Result<Option<String>> {
    let result = sqlx::query("SELECT name FROM 1c_users WHERE tg_id = ?")
        .bind(user_id)
        .fetch_optional(pool)
        .await?;

    Ok(result.map(|row: sqlx::mysql::MySqlRow| row.get("name")))
}

pub async fn find_user_tgid_by_name(pool: &MySqlPool, name: &str) -> Result<Option<i64>> {
    let result = sqlx::query("SELECT tg_id FROM 1c_users WHERE name = ?")
        .bind(name)
        .fetch_optional(pool)
        .await?;

    Ok(result.map(|row: sqlx::mysql::MySqlRow| row.get("tg_id")))
}

pub async fn create_user(pool: &MySqlPool, tg_id: i64, name: &str) -> Result<()> {
    sqlx::query("INSERT INTO 1c_users (tg_id, name) VALUES (?, ?)")
        .bind(tg_id)
        .bind(name)
        .execute(pool)
        .await?;

    Ok(())
}

// Проверка существования документа
pub async fn check_doc_exists(
    pool: &MySqlPool,
    doc_type: &str,
    filename: &str,
) -> Result<bool> {
    let result = sqlx::query("SELECT id FROM sign_docs WHERE type = ? AND filename = ? LIMIT 1")
        .bind(doc_type)
        .bind(filename)
        .fetch_optional(pool)
        .await?;

    Ok(result.is_some())
}

// Создание нового документа
pub async fn create_new_doc(
    pool: &MySqlPool,
    doc_type: &str,
    num: &str,
    author: &str,
    createdate: i64,
    tgid: &str,
    status: &str,
    filename: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO sign_docs (type, num, author, createdate, tgid, status, filename)
         VALUES (?, ?, ?, ?, ?, ?, ?)"
    )
        .bind(doc_type)
        .bind(num)
        .bind(author)
        .bind(createdate)
        .bind(tgid)
        .bind(status)
        .bind(filename)
        .execute(pool)
        .await?;

    Ok(())
}

// Получение документа по имени файла
pub async fn get_document_by_filename(
    pool: &MySqlPool,
    filename: &str,
) -> Result<Option<Docs>> {
    let result = sqlx::query_as::<_, Docs>("SELECT * FROM sign_docs WHERE filename = ? LIMIT 1")
        .bind(filename)
        .fetch_optional(pool)
        .await?;

    Ok(result)
}

// Обновление принимающего пользователя
pub async fn update_document_prin(
    pool: &MySqlPool,
    filename: &str,
    prinuser: &str,
) -> Result<()> {
    sqlx::query("UPDATE sign_docs SET prinuser = ?, status = 'signed' WHERE filename = ?")
        .bind(prinuser)
        .bind(filename)
        .execute(pool)
        .await?;

    Ok(())
}

// Обновление статуса документа
pub async fn update_document_status(
    pool: &MySqlPool,
    filename: &str,
    status: &str,
) -> Result<()> {
    sqlx::query("UPDATE sign_docs SET status = ? WHERE filename = ?")
        .bind(status)
        .bind(filename)
        .execute(pool)
        .await?;

    Ok(())
}

// Обновление содержимого документа
pub async fn update_document_content(
    pool: &MySqlPool,
    filename: &str,
    content: &str,
) -> Result<()> {
    sqlx::query("UPDATE sign_docs SET cont = ? WHERE filename = ?")
        .bind(content)
        .bind(filename)
        .execute(pool)
        .await?;

    Ok(())
}

// Получение содержимого документа
pub async fn get_document_content(
    pool: &MySqlPool,
    filename: &str,
) -> Result<Option<String>> {
    let result = sqlx::query("SELECT cont FROM sign_docs WHERE filename = ? LIMIT 1")
        .bind(filename)
        .fetch_optional(pool)
        .await?;

    Ok(result.and_then(|row: sqlx::mysql::MySqlRow| row.get::<Option<String>, _>("cont")))
}


// Обновление статуса документа с датой подписи
pub async fn update_document_status_full(
    pool: &MySqlPool,
    filename: &str,
    status: &str,
    signdate: i64,
) -> Result<()> {
    sqlx::query("UPDATE sign_docs SET status = ?, signdate = ? WHERE filename = ?")
        .bind(status)
        .bind(signdate)
        .bind(filename)
        .execute(pool)
        .await?;

    Ok(())
}

// Обновление статуса документа на "upsigned" (принято принимающим)
pub async fn update_document_status_prin(
    pool: &MySqlPool,
    filename: &str,
) -> Result<()> {
    sqlx::query("UPDATE sign_docs SET status = 'upsigned' WHERE filename = ?")
        .bind(filename)
        .execute(pool)
        .await?;

    Ok(())
}

// Поиск пользователя по Telegram ID
pub async fn find_user_by_tgid(
    pool: &MySqlPool,
    tgid: &str,
) -> Result<Option<String>> {
    let tgid_i64 = tgid.parse::<i64>().unwrap_or(0);

    let result = sqlx::query("SELECT name FROM 1c_users WHERE tg_id = ?")
        .bind(tgid_i64)
        .fetch_optional(pool)
        .await?;

    Ok(result.map(|row: sqlx::mysql::MySqlRow| row.get("name")))
}

// Обновление ID сообщения
pub async fn update_message_id(
    pool: &MySqlPool,
    filename: &str,
    msgid: i64,
) -> Result<()> {
    sqlx::query("UPDATE sign_docs SET msgid = ? WHERE filename = ?")
        .bind(msgid)
        .bind(filename)
        .execute(pool)
        .await?;

    Ok(())
}

// Обновление второго ID сообщения
pub async fn update_message_id2(
    pool: &MySqlPool,
    filename: &str,
    msgid2: i64,
) -> Result<()> {
    sqlx::query("UPDATE sign_docs SET msgid2 = ? WHERE filename = ?")
        .bind(msgid2)
        .bind(filename)
        .execute(pool)
        .await?;

    Ok(())
}

// Обновление третьего ID сообщения (для выполненных заявок)
pub async fn update_message_id3(
    pool: &MySqlPool,
    filename: &str,
    msgid3: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE sign_docs SET msgid3 = ? WHERE filename = ?")
        .bind(msgid3)
        .bind(filename)
        .execute(pool)
        .await?;

    Ok(())
}

// Обновление четвертого ID сообщения
pub async fn update_message_id4(
    pool: &MySqlPool,
    filename: &str,
    msgid4: i64,
) -> Result<()> {
    sqlx::query("UPDATE sign_docs SET msgid4 = ? WHERE filename = ?")
        .bind(msgid4)
        .bind(filename)
        .execute(pool)
        .await?;

    Ok(())
}

// Обновление визирующего пользователя
pub async fn update_document_signuser(
    pool: &MySqlPool,
    filename: &str,
    signuser: &str,
) -> Result<()> {
    sqlx::query("UPDATE sign_docs SET signuser = ? WHERE filename = ?")
        .bind(signuser)
        .bind(filename)
        .execute(pool)
        .await?;

    Ok(())
}

// Поиск статуса документа
pub async fn find_document_status(
    pool: &MySqlPool,
    doc_type: &str,
    num: &str,
) -> Result<Option<String>> {
    let result = sqlx::query("SELECT status FROM sign_docs WHERE type = ? AND num = ? LIMIT 1")
        .bind(doc_type)
        .bind(num)
        .fetch_optional(pool)
        .await?;

    Ok(result.map(|row: sqlx::mysql::MySqlRow| row.get("status")))
}

// Получение списка документов
pub async fn get_documents_list(
    pool: &MySqlPool,
) -> Result<Vec<Docs>> {
    let results = sqlx::query_as::<_, Docs>(
        "SELECT * FROM sign_docs ORDER BY signdate DESC LIMIT 100"
    )
        .fetch_all(pool)
        .await?;

    Ok(results)
}

// Получение списка документов по типу
pub async fn get_documents_by_type(
    pool: &MySqlPool,
    doc_type: &str,
) -> Result<Vec<(String, String)>> {
    let results = sqlx::query("SELECT num, status FROM sign_docs WHERE type = ? ORDER BY num DESC LIMIT 1000")
        .bind(doc_type)
        .map(|row: sqlx::mysql::MySqlRow| {
            (
                row.get::<Option<String>, _>("num").unwrap_or_else(|| "Без номера".to_string()),
                row.get::<String, _>("status")
            )
        })
        .fetch_all(pool)
        .await?;

    Ok(results)
}

// Получение всех документов, требующих действия принимающего
pub async fn get_documents_for_prinuser(
    pool: &MySqlPool,
    prinuser: &str,
) -> Result<Vec<Docs>> {
    let results = sqlx::query_as::<_, Docs>(
        "SELECT * FROM sign_docs WHERE prinuser = ? AND status = 'signed' ORDER BY signdate DESC"
    )
        .bind(prinuser)
        .fetch_all(pool)
        .await?;

    Ok(results)
}

// Получение всех документов, требующих подписи визирующего
pub async fn get_documents_for_signuser(
    pool: &MySqlPool,
    signuser: &str,
) -> Result<Vec<Docs>> {
    let results = sqlx::query_as::<_, Docs>(
        "SELECT * FROM sign_docs WHERE signuser = ? AND status = 'unsigned' ORDER BY createdate DESC"
    )
        .bind(signuser)
        .fetch_all(pool)
        .await?;

    Ok(results)
}

