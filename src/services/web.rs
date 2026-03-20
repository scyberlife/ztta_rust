use actix_web::{web, App, HttpResponse, HttpServer, HttpRequest, middleware, error};
use actix_web::{error::ResponseError, http::StatusCode};
use actix_multipart::Multipart;
use futures::{StreamExt};
use serde::{Serialize, Deserialize};
use std::sync::Arc;
use std::io::Write;
use std::path::Path;
use std::fs::{self, File};
use sqlx::mysql::MySqlPool;
use sqlx::Row; // Добавляем импорт трейта Row для доступа к методу get
use teloxide::{prelude::*, types::{InputFile, ChatId}};
use chrono::{Utc, Local};
use log::{info, warn, error, debug};
use uuid::Uuid;
use std::future::{ready, Ready};
use actix_web::{
    dev::{forward_ready, Service, ServiceRequest, ServiceResponse, Transform},
};
use futures::future::LocalBoxFuture;
use anyhow::Context; // Добавляем импорт Context для обработки ошибок
use crate::config;
use crate::models;
use rand::random;

// Определяем тип-обертку для anyhow::Error
#[derive(Debug)]
struct AppError(anyhow::Error);

// Реализуем std::fmt::Display для AppError
impl std::fmt::Display for AppError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

// Реализуем std::error::Error для AppError
impl std::error::Error for AppError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

// Реализуем трейт ResponseError для AppError
impl ResponseError for AppError {
    fn status_code(&self) -> StatusCode {
        StatusCode::INTERNAL_SERVER_ERROR
    }

    fn error_response(&self) -> HttpResponse {
        HttpResponse::InternalServerError().body(self.0.to_string())
    }
}

// Добавляем преобразование из anyhow::Error в AppError
impl From<anyhow::Error> for AppError {
    fn from(err: anyhow::Error) -> Self {
        AppError(err)
    }
}

// Middleware для логирования всех запросов
pub struct RequestLogger;

impl<S, B> Transform<S, ServiceRequest> for RequestLogger
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = actix_web::Error>,
    S::Future: 'static,
    B: 'static,
{
    type Response = ServiceResponse<B>;
    type Error = actix_web::Error;
    type InitError = ();
    type Transform = RequestLoggerMiddleware<S>;
    type Future = Ready<Result<Self::Transform, Self::InitError>>;

    fn new_transform(&self, service: S) -> Self::Future {
        ready(Ok(RequestLoggerMiddleware { service }))
    }
}

pub struct RequestLoggerMiddleware<S> {
    service: S,
}

impl<S, B> Service<ServiceRequest> for RequestLoggerMiddleware<S>
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = actix_web::Error>,
    S::Future: 'static,
    B: 'static,
{
    type Response = ServiceResponse<B>;
    type Error = actix_web::Error;
    type Future = LocalBoxFuture<'static, Result<Self::Response, Self::Error>>;

    forward_ready!(service);

    fn call(&self, req: ServiceRequest) -> Self::Future {
        let path = req.path().to_owned();
        let method = req.method().to_string();
        let addr = req.connection_info().peer_addr().unwrap_or("unknown").to_owned();
        let headers = format!("{:?}", req.headers());

        let now = chrono::Local::now().format("%Y-%m-%d %H:%M:%S%.3f").to_string();
        info!("[{}] ВХОДЯЩИЙ ЗАПРОС: {} {} от {}", now, method, path, addr);
        info!("[{}] ЗАГОЛОВКИ ЗАПРОСА: {}", now, headers);

        let fut = self.service.call(req);

        Box::pin(async move {
            let res = fut.await?;
            // Получаем текущее время для лога ответа
            let now = chrono::Local::now().format("%Y-%m-%d %H:%M:%S%.3f").to_string();
            info!("[{}] ИСХОДЯЩИЙ ОТВЕТ: {} для {} {} (статус: {})",
      now, res.status().as_u16(), method, path, res.status());
            Ok(res)
        })
    }
}

#[derive(Serialize, Deserialize)]
struct DocumentResponse {
    status: String,
    message: String,
}

#[derive(Serialize)]
struct DocumentInfo {
    #[serde(rename = "type")]
    doc_type: String,
    num: String,
    author: String,
    status: String,
    signuser: Option<String>,
    signdate: Option<i64>,
    filename: String,
}

#[derive(Serialize)]
struct DocumentList {
    #[serde(rename = "1c_docs")]
    docs: Vec<DocumentInfo>,
}

// Универсальный обработчик для совместимости с Python-версией
async fn handle_universal(
    req: HttpRequest,
    payload: Option<Multipart>,
    query: web::Query<std::collections::HashMap<String, String>>,
    pool: web::Data<Arc<MySqlPool>>,
    config: web::Data<Arc<config::Config>>,
    bot: web::Data<Bot>,
) -> Result<HttpResponse, AppError> {
    info!("Получен универсальный запрос: метод={}, путь={}", req.method(), req.path());

    // Получаем ссылку на базу данных для запросов
    let pool_ref = pool.get_ref().as_ref();

    // Проверяем метод запроса
    if req.method() == "POST" {
        // Проверяем, является ли это запросом на оповещение
        let is_notification = req.headers()
            .get("X-Request-Type")
            .and_then(|v| v.to_str().ok())
            .map(|s| s == "notification")
            .unwrap_or(false);

        // Также проверяем параметр в URL (query parameter)
        let is_notification_query = query.get("type").map(|t| t == "notification").unwrap_or(false);

        // Если это запрос на оповещение, вызываем соответствующий обработчик
        if is_notification || is_notification_query {
            if let Some(multipart) = payload {
                return handle_notification_upload(multipart, config, bot).await;
            } else {
                return Ok(HttpResponse::BadRequest().body("Отсутствуют данные формы для оповещения"));
            }
        }

        // Иначе обрабатываем как обычный запрос загрузки документа
        if let Some(multipart) = payload {
            return handle_document_upload(req, multipart, pool, config, bot).await;
        } else {
            return Ok(HttpResponse::BadRequest().body("Отсутствуют данные формы"));
        }
    } else if req.method() == "GET" {
        // Для GET запросов проверяем наличие параметров
        if !query.is_empty() && query.contains_key("doctype") && query.contains_key("num") {
            // Запрос статуса документа
            match models::find_document_status(pool_ref, &query.get("doctype").cloned().unwrap_or_default(),
                                               &query.get("num").cloned().unwrap_or_default()).await {
                Ok(Some(status)) => {
                    info!("Статус документа: {}", status);
                    return Ok(HttpResponse::Ok().body(status));
                },
                Ok(None) => {
                    warn!("Документ не найден: тип={}, номер={}", 
                          query.get("doctype").unwrap_or(&String::from("?")), 
                          query.get("num").unwrap_or(&String::from("?")));
                    return Ok(HttpResponse::Ok().body("Unknown data"));
                },
                Err(e) => {
                    error!("Ошибка при поиске статуса документа: {}", e);
                    return Ok(HttpResponse::InternalServerError().body(format!("Error: {}", e)));
                }
            }
        } else {
            // Запрос списка документов
            match models::get_documents_list(pool_ref).await {
                Ok(docs) => {
                    // Преобразуем данные в формат, ожидаемый 1C
                    let doc_list = DocumentList {
                        docs: docs.iter().map(|doc| DocumentInfo {
                            doc_type: doc.r#type.clone(),
                            num: doc.num.clone().unwrap_or_default(),
                            author: doc.author.clone(),
                            status: doc.status.clone(),
                            signuser: doc.signuser.clone(),
                            signdate: doc.signdate,
                            filename: doc.filename.clone(),
                        }).collect(),
                    };

                    // Сериализуем в JSON и возвращаем
                    match serde_json::to_string(&doc_list) {
                        Ok(json) => {
                            info!("Возвращен список документов: {} записей", doc_list.docs.len());
                            return Ok(HttpResponse::Ok().content_type("application/json").body(json));
                        },
                        Err(e) => {
                            error!("Ошибка сериализации JSON: {}", e);
                            return Ok(HttpResponse::InternalServerError().body(format!("Error: {}", e)));
                        }
                    }
                },
                Err(e) => {
                    error!("Ошибка при получении списка документов: {}", e);
                    return Ok(HttpResponse::InternalServerError().body(format!("Error: {}", e)));
                }
            }
        }
    }

    // Если ничего не подошло
    Ok(HttpResponse::NotFound().body("404 Not Found"))
}

// Базовый маршрут для проверки, что сервер работает
async fn handle_root() -> Result<HttpResponse, AppError> {
    info!("Обработка запроса к корневому маршруту /");
    Ok(HttpResponse::Ok().body("Сервер работает! Используйте эндпоинт для обмена документами."))
}

// Обработчик загрузки документов из 1C
async fn handle_document_upload(
    _req: HttpRequest,
    mut payload: Multipart,
    pool: web::Data<Arc<MySqlPool>>,
    config: web::Data<Arc<config::Config>>,
    bot: web::Data<Bot>,
) -> Result<HttpResponse, AppError> {
    info!("Получен запрос на загрузку документа (POST /)");

    // Получаем ссылки на пул для разных типов запросов
    let pool_ref = pool.get_ref().as_ref();

    // Структура для хранения всех полей
    #[derive(Default)]
    struct FormData {
        docfile_data: Option<Vec<u8>>,
        docfile_name: String,
        doctype: String,
        num: String,
        author: String,
        tgid: String,
        human: String,
        content: String,
        signuser: String,
        prinuser: String,
    }

    let mut form_data = FormData::default();
    let doc_folder = &config.misc.doc_folder;

    // ЭТАП 1: ЧИТАЕМ ВСЕ ПОЛЯ БЕЗ ПРИНЯТИЯ РЕШЕНИЙ
    info!("Этап 1: Чтение всех полей формы");
    while let Some(item) = payload.next().await {
        let mut field = item.map_err(|e| {
            error!("Ошибка при обработке поля формы: {}", e);
            anyhow::anyhow!("Ошибка при обработке поля формы: {}", e)
        })?;

        let content_disposition = field.content_disposition();
        let field_name = content_disposition.get_name().unwrap_or("");

        info!("Чтение поля: {}", field_name);

        match field_name {
            "docfile" => {
                // Получаем имя файла
                let filename = sanitize_filename::sanitize(
                    content_disposition
                        .get_filename()
                        .unwrap_or(&format!("{}.pdf", Uuid::new_v4()))
                );
                form_data.docfile_name = filename;

                // Читаем данные файла в память (всегда)
                let mut file_data = Vec::new();
                while let Some(chunk) = field.next().await {
                    let data = chunk.map_err(|e| {
                        error!("Ошибка при чтении данных файла: {}", e);
                        anyhow::anyhow!("Ошибка при чтении данных файла: {}", e)
                    })?;
                    file_data.extend_from_slice(&data);
                }
                form_data.docfile_data = Some(file_data);
                info!("Файл прочитан в память: {}", form_data.docfile_name);
            }
            "doctype" => {
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля doctype: {}", e)
                    })?);
                }
                form_data.doctype = String::from_utf8(buffer).unwrap_or_default();
                info!("Тип документа: {}", form_data.doctype);
            }
            "num" => {
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля num: {}", e)
                    })?);
                }
                form_data.num = String::from_utf8(buffer).unwrap_or_default();
            }
            "author" => {
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля author: {}", e)
                    })?);
                }
                form_data.author = String::from_utf8(buffer).unwrap_or_default();
            }
            "tgid" => {
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля tgid: {}", e)
                    })?);
                }
                form_data.tgid = String::from_utf8(buffer).unwrap_or_default();
            }
            "human" => {
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля human: {}", e)
                    })?);
                }
                form_data.human = String::from_utf8(buffer).unwrap_or_default();
            }
            "cont" => {
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля cont: {}", e)
                    })?);
                }
                form_data.content = String::from_utf8(buffer).unwrap_or_default();
            }
            "signuser" => {
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля signuser: {}", e)
                    })?);
                }
                form_data.signuser = String::from_utf8(buffer).unwrap_or_default();
            }
            "prinuser" => {
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля prinuser: {}", e)
                    })?);
                }
                form_data.prinuser = String::from_utf8(buffer).unwrap_or_default();
            }
            _ => {
                info!("Игнорируем неизвестное поле: {}", field_name);
                while let Some(_) = field.next().await {}
            }
        }
    }

    info!("Этап 1 завершен. Все поля прочитаны.");
    info!("Полученные данные: doctype='{}', tgid='{}', filename='{}', content_length={}",
          form_data.doctype, form_data.tgid, form_data.docfile_name, form_data.content.len());

    // ЭТАП 2: ПРОВЕРЯЕМ notification_zayavka СРАЗУ И ЧЕТКО
    if form_data.doctype.trim() == "notification_zayavka" {
        info!("🔥🔥🔥 ОБНАРУЖЕН notification_zayavka - СПЕЦИАЛЬНАЯ ОБРАБОТКА 🔥🔥🔥");

        // Проверяем наличие tgid для уведомления
        if form_data.tgid.is_empty() {
            error!("❌ Для notification_zayavka требуется указать tgid");
            return Ok(HttpResponse::BadRequest().body("Для notification_zayavka требуется указать tgid"));
        }

        // Преобразуем tgid в число
        let tgid_i64 = form_data.tgid.parse::<i64>().unwrap_or(0);
        if tgid_i64 <= 0 {
            error!("❌ Некорректный tgid для notification_zayavka: {}", form_data.tgid);
            return Ok(HttpResponse::BadRequest().body(format!("Некорректный tgid: {}", form_data.tgid)));
        }

        // Формируем текст уведомления - ТОЛЬКО содержимое cont
        let notification_text = if !form_data.content.is_empty() {
            form_data.content.replace(";", "\n")
        } else {
            "📢 Уведомление по заявке".to_string()
        };

        info!("📱 Отправляем ТОЛЬКО ТЕКСТ без документа и кнопок");
        info!("📝 Текст: {}", notification_text.chars().take(200).collect::<String>());

        // Отправляем ТОЛЬКО текстовое сообщение БЕЗ документа и БЕЗ кнопок
        let real_bot = bot.as_ref().clone();

        match real_bot.send_message(ChatId(tgid_i64), &notification_text).await {
            Ok(message) => {
                info!("✅ УСПЕШНО! Уведомление notification_zayavka отправлено, ID: {}", message.id.0);
                info!("🎉 notification_zayavka ОБРАБОТАНО БЕЗ КНОПОК И ФАЙЛОВ");
                return Ok(HttpResponse::Ok().body("NOTIFICATION_SENT"));
            },
            Err(e) => {
                error!("❌ ОШИБКА при отправке уведомления: {}", e);
                return Ok(HttpResponse::InternalServerError().body(format!("Ошибка отправки уведомления: {}", e)));
            }
        }
    }

    // ЭТАП 3: ОБЫЧНАЯ ОБРАБОТКА ДЛЯ ВСЕХ ОСТАЛЬНЫХ ТИПОВ ДОКУМЕНТОВ
    info!("=== ОБРАБОТКА ОБЫЧНОГО ДОКУМЕНТА ===");
    info!("Тип документа: '{}' - обрабатываем как обычный документ", form_data.doctype);

    if form_data.docfile_data.is_none() || form_data.docfile_name.is_empty() {
        error!("❌ Для обычного документа требуется файл");
        return Ok(HttpResponse::BadRequest().body("Для обычного документа требуется файл"));
    }

    // Создаём директорию для документов, если она не существует
    if !Path::new(doc_folder).exists() {
        fs::create_dir_all(doc_folder).map_err(|e| {
            error!("Не удалось создать директорию: {}", e);
            anyhow::anyhow!("Не удалось создать директорию: {}", e)
        })?;
    }

    // Сохраняем файл на диск для обычных документов
    if let Some(file_data) = form_data.docfile_data {
        let filepath = format!("{}{}", doc_folder, form_data.docfile_name);
        let mut f = File::create(&filepath).map_err(|e| {
            error!("Ошибка при создании файла: {}", e);
            anyhow::anyhow!("Ошибка при создании файла: {}", e)
        })?;

        f.write_all(&file_data).map_err(|e| {
            error!("Ошибка при записи данных: {}", e);
            anyhow::anyhow!("Ошибка при записи данных: {}", e)
        })?;
        info!("Файл успешно сохранен на диск: {}", filepath);
    }

    // Копируем данные для дальнейшего использования
    let docfile_name = form_data.docfile_name;
    let doctype = form_data.doctype;
    let num = form_data.num;
    let author = form_data.author;
    let tgid = form_data.tgid;
    let mut human = form_data.human;
    let content = form_data.content;
    let signuser = form_data.signuser;
    let prinuser = form_data.prinuser;

    // Генерируем уникальный идентификатор запроса для предотвращения дублирования
    let request_id = format!("{}:{}:{}:{}:{}", doctype, num, author, docfile_name, Utc::now().timestamp());
    let cache_key = format!("REQUEST:{}", request_id);

    // Проверяем, не был ли недавно обработан аналогичный запрос (используем транзакцию для блокировки)
    let mut tx = pool.begin().await.context("Ошибка начала транзакции")?;

    // Проверяем существование записи в кеше запросов (реализуем через временную таблицу)
    let cache_exists = sqlx::query("SELECT 1 FROM (SELECT 1) AS tmp WHERE EXISTS (SELECT 1 FROM request_cache WHERE request_key = ? AND created_at > DATE_SUB(NOW(), INTERVAL 60 SECOND))")
        .bind(&cache_key)
        .fetch_optional(&mut *tx)
        .await
        .context("Ошибка проверки кеша запросов")?
        .is_some();

    if cache_exists {
        // Запрос является дубликатом, отменяем транзакцию и возвращаем ответ
        tx.rollback().await.context("Ошибка отмены транзакции")?;
        info!("Обнаружен дублирующий запрос для документа {}, пропускаем обработку", docfile_name);
        return Ok(HttpResponse::Ok().body("DUPLICATE_REQUEST"));
    }

    // Добавляем запись в кеш запросов (исправленный вариант без прямого создания структуры)
    if let Err(e) = sqlx::query("INSERT INTO request_cache (request_key, created_at) VALUES (?, NOW())")
        .bind(&cache_key)
        .execute(&mut *tx)
        .await
    {
        warn!("Не удалось добавить запрос в кеш: {}, продолжаем обработку", e);
    }

    // Фиксируем транзакцию кеша
    tx.commit().await.context("Ошибка фиксации транзакции")?;

    info!("Получен документ: тип={}, файл={}, номер={}, автор={}", doctype, docfile_name, num, author);
    info!("Дополнительные данные: prinuser={}, signuser={}, human={}",
           prinuser, signuser, human);

    // Если поле human пустое, используем "viz" по умолчанию
    if human.is_empty() {
        human = "viz".to_string();
        info!("Поле human отсутствует, используем значение по умолчанию: viz");
    }

    // Начинаем транзакцию для обновления документа
    let mut tx = pool.begin().await.context("Ошибка начала транзакции")?;

    // Проверяем, существует ли документ в базе данных
    let check_doc = sqlx::query("SELECT 1 FROM sign_docs WHERE filename = ? FOR UPDATE")
        .bind(&docfile_name)
        .fetch_optional(&mut *tx)
        .await
        .context("Ошибка при проверке документа")?
        .is_some();

    // Если документ существует, получаем его текущие данные
    let existing_doc = if check_doc {
        sqlx::query_as::<_, models::Docs>("SELECT * FROM sign_docs WHERE filename = ?")
            .bind(&docfile_name)
            .fetch_optional(pool_ref)
            .await
            .context("Ошибка при получении документа")?
    } else {
        None
    };

    // Текущее время в формате Unix timestamp
    let current_time = Utc::now().timestamp();

    // Сохраняем предыдущее время создания (для отслеживания изменений)
    let previous_createdate = existing_doc.as_ref().and_then(|doc| doc.createdate);

    // Проверяем, был ли изменен документ (если существует)
    let was_modified = if let Some(prev_time) = previous_createdate {
        // Если текущее время больше предыдущего + 60 секунд, считаем что документ изменился
        current_time > prev_time + 60
    } else {
        // Если документа нет, то это новый документ
        true
    };

    // Если документ не существует, создаём новую запись
    if !check_doc {
        // Создаём новый документ в транзакции
        sqlx::query("INSERT INTO sign_docs (type, num, author, createdate, tgid, status, filename, cont) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
            .bind(&doctype)
            .bind(&num.replace(" ", ""))
            .bind(&author)
            .bind(current_time)
            .bind(&tgid)
            .bind("unsigned")
            .bind(&docfile_name)
            .bind(&content) // Сохраняем содержание
            .execute(&mut *tx)
            .await
            .context("Ошибка при создании документа")?;

        info!("Создан новый документ в базе данных: {}", docfile_name);

        // Устанавливаем визирующего и принимающего, если они указаны
        if !signuser.is_empty() {
            sqlx::query("UPDATE sign_docs SET signuser = ? WHERE filename = ?")
                .bind(&signuser)
                .bind(&docfile_name)
                .execute(&mut *tx)
                .await
                .context("Ошибка обновления визирующего")?;

            info!("Установлен визирующий для документа: {}, signuser: {}", docfile_name, signuser);
        }

        if !prinuser.is_empty() {
            sqlx::query("UPDATE sign_docs SET prinuser = ? WHERE filename = ?")
                .bind(&prinuser)
                .bind(&docfile_name)
                .execute(&mut *tx)
                .await
                .context("Ошибка обновления принимающего")?;

            info!("Установлен принимающий для документа: {}, prinuser: {}", docfile_name, prinuser);
        }
    } else {
        // Документ существует, обновляем в зависимости от типа пользователя и текущего состояния
        if let Some(ref doc) = existing_doc {
            // Обновляем время создания (модификации) если документ изменился
            if was_modified {
                sqlx::query("UPDATE sign_docs SET createdate = ? WHERE filename = ?")
                    .bind(current_time)
                    .bind(&docfile_name)
                    .execute(&mut *tx)
                    .await
                    .context("Ошибка при обновлении времени модификации")?;

                info!("Обновлено время модификации документа: {}", docfile_name);
            }

            // Обновляем поля документа новыми данными, если они предоставлены
            if !num.is_empty() && doc.num.as_ref().map_or(true, |n| *n != num) {
                // Обновляем номер документа, если он изменился
                sqlx::query("UPDATE sign_docs SET num = ? WHERE filename = ?")
                    .bind(&num)
                    .bind(&docfile_name)
                    .execute(&mut *tx)
                    .await
                    .context("Ошибка при обновлении номера документа")?;

                info!("Обновлен номер документа: {}, num: {}", docfile_name, num);
            }

            if !content.is_empty() && doc.cont.as_ref().map_or(true, |c| *c != content) {
                sqlx::query("UPDATE sign_docs SET cont = ? WHERE filename = ?")
                    .bind(&content)
                    .bind(&docfile_name)
                    .execute(&mut *tx)
                    .await
                    .context("Ошибка при обновлении содержимого документа")?;

                info!("Обновлено содержимое документа: {}", docfile_name);
            }

            if !author.is_empty() && author != doc.author {
                // Обновляем автора документа, если он изменился
                sqlx::query("UPDATE sign_docs SET author = ? WHERE filename = ?")
                    .bind(&author)
                    .bind(&docfile_name)
                    .execute(&mut *tx)
                    .await
                    .context("Ошибка при обновлении автора документа")?;

                info!("Обновлен автор документа: {}, author: {}", docfile_name, author);
            }

            // Если документ был в статусе "decline" (отклонен), меняем его обратно на "unsigned"
            if doc.status == "decline" || doc.status == "declined_by_prin" {
                sqlx::query("UPDATE sign_docs SET status = 'unsigned' WHERE filename = ?")
                    .bind(&docfile_name)
                    .execute(&mut *tx)
                    .await
                    .context("Ошибка при обновлении статуса документа")?;

                info!("Обновлен статус документа: {}, статус: unsigned (был отклонен ранее)", docfile_name);
            }

            // Обновляем принимающего или визирующего в зависимости от типа
            if human == "prin" {
                // Для принимающего
                if !prinuser.is_empty() {
                    sqlx::query("UPDATE sign_docs SET prinuser = ? WHERE filename = ?")
                        .bind(&prinuser)
                        .bind(&docfile_name)
                        .execute(&mut *tx)
                        .await
                        .context("Ошибка при обновлении принимающего")?;

                    info!("Обновлен принимающий для документа: {}, prinuser: {}", docfile_name, prinuser);
                } else if !tgid.is_empty() {
                    // Если принимающий не указан напрямую, но есть tgid, ищем пользователя
                    if let Ok(Some(username)) = models::find_user_by_tgid(pool_ref, &tgid).await {
                        sqlx::query("UPDATE sign_docs SET prinuser = ? WHERE filename = ?")
                            .bind(&username)
                            .bind(&docfile_name)
                            .execute(&mut *tx)
                            .await
                            .context("Ошибка при обновлении принимающего")?;

                        info!("Обновлен принимающий на основе tgid для документа: {}, prinuser: {}",
                           docfile_name, username);
                    }
                }
            } else {
                // Для визирующего
                if !signuser.is_empty() {
                    sqlx::query("UPDATE sign_docs SET signuser = ? WHERE filename = ?")
                        .bind(&signuser)
                        .bind(&docfile_name)
                        .execute(&mut *tx)
                        .await
                        .context("Ошибка при обновлении визирующего")?;

                    info!("Обновлен визирующий для документа: {}, signuser: {}", docfile_name, signuser);
                } else if !tgid.is_empty() {
                    // Если визирующий не указан напрямую, но есть tgid, ищем пользователя
                    if let Ok(Some(username)) = models::find_user_by_tgid(pool_ref, &tgid).await {
                        sqlx::query("UPDATE sign_docs SET signuser = ? WHERE filename = ?")
                            .bind(&username)
                            .bind(&docfile_name)
                            .execute(&mut *tx)
                            .await
                            .context("Ошибка при обновлении визирующего")?;

                        info!("Обновлен визирующий на основе tgid для документа: {}, signuser: {}",
                           docfile_name, username);
                    }
                }
            }
        }
    }

    // Фиксируем транзакцию обновления документа
    tx.commit().await.context("Ошибка завершения транзакции")?;

    // Формируем содержимое сообщения
    let content_text = content.replace(";", "\n");
    let mut text_message = format!(
        "Документ: {} \nНомер: {}\nАвтор: {}",
        doctype,
        num,
        author
    );

    if !content_text.is_empty() {
        text_message.push_str(&format!("\n\nСодержание:\n{}", content_text));
    }

    // Определяем текущий статус документа
    let current_status = if let Some(ref doc) = existing_doc {
        doc.status.clone()
    } else {
        "unsigned".to_string()
    };

    // Отправляем документ в Telegram только если указан tgid
    let tgid_i64 = tgid.parse::<i64>().unwrap_or(0);
    if tgid_i64 > 0 {
        // Используем семафор для ограничения количества одновременных отправок
        lazy_static::lazy_static! {
          static ref TELEGRAM_SEMAPHORE: tokio::sync::Semaphore = tokio::sync::Semaphore::new(3);
      }

        // Получаем разрешение семафора
        let _permit = TELEGRAM_SEMAPHORE.acquire().await.expect("Ошибка получения разрешения семафора");

        let filepath = format!("{}{}", doc_folder, docfile_name);

        // Проверка существования файла перед попыткой отправки
        if !Path::new(&filepath).exists() {
            error!("Файл не найден: {}", filepath);
            return Ok(HttpResponse::BadRequest().body(format!("Файл не найден: {}", docfile_name)));
        }

        // Настройка для повторных попыток
        let max_retries = 1; // Уменьшаем до 1 повторной попытки
        let base_delay_ms = 5000; // Увеличиваем начальную задержку до 5 секунд

        // Модифицируем создание уникального ключа сообщения с учетом роли и типа документа
        let message_unique_key = format!("MSG:{}:{}:{}:{}",
                                         tgid_i64,
                                         docfile_name,
                                         human,
                                         chrono::Utc::now().timestamp() // Используем текущее время для уникальности
        );

        // Получаем информацию о последней версии документа и последней отправке
        // Проверяем, был ли документ изменен с момента последней отправки
        let message_exists = sqlx::query(
            "SELECT ml.id, ml.sent_at FROM message_log ml
           WHERE ml.message_key LIKE ? AND ml.sent_at > DATE_SUB(NOW(), INTERVAL 24 HOUR)
           ORDER BY ml.sent_at DESC LIMIT 1"
        )
            .bind(format!("MSG:{}:{}:{}:%", tgid_i64, docfile_name, human))
            .fetch_optional(pool_ref)
            .await
            .context("Ошибка проверки лога сообщений")?;

        // Определяем, нужно ли пропустить отправку
        let should_skip = if let Some(row) = message_exists {
            // Если документ был изменен или статус изменился, отправляем снова
            if was_modified ||
                current_status == "decline" ||
                current_status == "declined_by_prin" ||
                current_status == "unsigned" {
                info!("Документ {} был изменен или отклонен, отправляем обновленную версию пользователю {} в роли {}",
                    docfile_name, tgid_i64, human);
                false
            } else {
                // Проверяем время последней отправки
                let sent_at: chrono::NaiveDateTime = row.get("sent_at");
                let now = chrono::Utc::now().naive_utc();
                let minutes_since_last_send = (now - sent_at).num_minutes();

                // Если прошло менее 1 минут с последней отправки, пропускаем
                if minutes_since_last_send < 1 {
                    info!("Документ {} был отправлен пользователю {} в роли {} менее 1 минут назад, пропускаем",
                        docfile_name, tgid_i64, human);
                    true
                } else {
                    // Если прошло более 5 минут, отправляем снова
                    info!("С момента последней отправки документа {} пользователю {} прошло {} минут, отправляем снова",
                        docfile_name, tgid_i64, minutes_since_last_send);
                    false
                }
            }
        } else {
            // Нет записи о предыдущей отправке, отправляем
            info!("Нет записи о предыдущей отправке документа {} пользователю {}, отправляем",
                docfile_name, tgid_i64);
            false
        };

        if should_skip {
            return Ok(HttpResponse::Ok().body("RECENTLY_SENT_UNCHANGED_DOCUMENT"));
        }

        // Регистрируем попытку отправки этого сообщения перед фактической отправкой
        sqlx::query("INSERT INTO message_log (message_key, sent_at) VALUES (?, NOW())")
            .bind(&message_unique_key)
            .execute(pool_ref)
            .await
            .context("Ошибка записи в лог сообщений")?;

        // Создаём клавиатуру в зависимости от типа получателя
        let keyboard = if human == "prin" {
            // Для принимающего
            teloxide::types::InlineKeyboardMarkup::new([
                [
                    teloxide::types::InlineKeyboardButton::callback(
                        "✅ Принять",
                        format!("document/accept/{}", docfile_name)
                    ),
                    teloxide::types::InlineKeyboardButton::callback(
                        "❌ Отклонить",
                        format!("document/reject/{}", docfile_name)
                    ),
                ],
            ])
        } else {
            // Для визирующего
            teloxide::types::InlineKeyboardMarkup::new([
                [
                    teloxide::types::InlineKeyboardButton::callback(
                        "✅ Одобряем",
                        format!("document/yes/{}", docfile_name)
                    ),
                    teloxide::types::InlineKeyboardButton::callback(
                        "❌ Не одобряем",
                        format!("document/no/{}", docfile_name)
                    ),
                ],
            ])
        };

        // Дополняем сообщение информацией о статусе для уже обработанных документов
        if current_status == "signed" || current_status == "upsigned" {
            let status_text = match current_status.as_str() {
                "signed" => "✅ Документ уже подписан",
                "upsigned" => "✅ Документ принят",
                _ => ""
            };

            if !status_text.is_empty() {
                text_message.push_str(&format!("\n\n{}", status_text));

                // Добавляем информацию о подписавшем, если есть
                if let Some(doc) = &existing_doc {
                    if let Some(sign_user) = &doc.signuser {
                        if !sign_user.is_empty() {
                            text_message.push_str(&format!("\nПодписал: {}", sign_user));
                        }
                    }

                    // Добавляем информацию о принявшем, если документ принят
                    if current_status == "upsigned" {
                        if let Some(prin_user) = &doc.prinuser {
                            if !prin_user.is_empty() {
                                text_message.push_str(&format!("\nПринял: {}", prin_user));
                            }
                        }
                    }
                }
            }
        }

        // Улучшенный алгоритм отправки с контролем дубликатов
        let real_bot = bot.as_ref().clone();
        let mut sent_successfully = false;

        for attempt in 0..=max_retries {
            if attempt > 0 {
                // Ждем перед повторной попыткой
                let backoff = base_delay_ms * (2_u32.pow(attempt as u32));
                let jitter = rand::random::<u32>() % (backoff / 4);
                let delay = backoff + jitter;
                info!("Ожидание {} мс перед повторной попыткой #{}", delay, attempt);
                tokio::time::sleep(tokio::time::Duration::from_millis(delay as u64)).await;
            }

            // Проверяем существование файла перед каждой попыткой
            if !Path::new(&filepath).exists() {
                error!("Файл больше не существует: {}", filepath);
                return Ok(HttpResponse::BadRequest().body(format!("Файл больше не существует: {}", docfile_name)));
            }

            // Проверяем длину текста сообщения и при необходимости обрезаем
            let caption_text = if text_message.len() > 1020 {
                // Обрезаем текст и добавляем многоточие
                let short_text = text_message.chars().take(1017).collect::<String>() + "...";
                info!("Текст подписи к документу слишком длинный, обрезан до 1020 символов");
                short_text
            } else {
                text_message.clone()
            };

            // Устанавливаем таймаут для отправки сообщения
            let timeout = tokio::time::timeout(
                tokio::time::Duration::from_secs(20), // Увеличиваем таймаут до 20 секунд
                real_bot.send_document(
                    ChatId(tgid_i64),
                    InputFile::file(filepath.clone())
                )
                    .caption(caption_text)
                    .reply_markup(keyboard.clone())
            );

            match timeout.await {
                Ok(result) => match result {
                    Ok(message) => {
                        // Сообщение успешно отправлено
                        sent_successfully = true;

                        // Обновляем message_id в базе данных в зависимости от типа
                        if human == "prin" {
                            // Для принимающего обновляем msgid2
                            models::update_message_id2(pool_ref, &docfile_name, message.id.0 as i64).await
                                .map_err(|e| {
                                    error!("Ошибка при обновлении ID сообщения: {}", e);
                                    anyhow::anyhow!("Ошибка при обновлении ID сообщения: {}", e)
                                })?;
                            info!("Документ отправлен принимающему, ID сообщения: {}", message.id.0);
                        } else {
                            // Для визирующего обновляем msgid
                            models::update_message_id(pool_ref, &docfile_name, message.id.0 as i64).await
                                .map_err(|e| {
                                    error!("Ошибка при обновлении ID сообщения: {}", e);
                                    anyhow::anyhow!("Ошибка при обновлении ID сообщения: {}", e)
                                })?;
                            info!("Документ отправлен визирующему, ID сообщения: {}", message.id.0);
                        }

                        // Если текст был обрезан, отправляем остаток отдельным сообщением
                        if text_message.len() > 1020 {
                            // Добавляем небольшую задержку перед отправкой второго сообщения
                            tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;

                            // Отправляем оставшуюся часть текста
                            let remaining_text = format!(
                                "Продолжение описания документа {}:\n\n{}",
                                docfile_name,
                                &text_message[1017..] // Отправляем оставшуюся часть
                            );

                            match real_bot.send_message(ChatId(tgid_i64), remaining_text).await {
                                Ok(_) => info!("Отправлена дополнительная часть описания документа"),
                                Err(e) => warn!("Ошибка при отправке дополнительной части описания: {}", e)
                            }
                        }

                        // Находим пользователя по tgid и обновляем соответствующее поле
                        let user = models::find_user_by_tgid(pool_ref, &tgid).await
                            .map_err(|e| {
                                error!("Ошибка при поиске пользователя: {}", e);
                                anyhow::anyhow!("Ошибка при поиске пользователя: {}", e)
                            })?;

                        if let Some(username) = user {
                            // Начинаем новую транзакцию для обновления
                            let mut tx = pool.begin().await.context("Ошибка начала транзакции")?;

                            if human == "prin" {
                                // Проверяем, есть ли уже принимающий
                                let current_prin = sqlx::query("SELECT prinuser FROM sign_docs WHERE filename = ? FOR UPDATE")
                                    .bind(&docfile_name)
                                    .fetch_optional(&mut *tx)
                                    .await
                                    .context("Ошибка получения принимающего")?
                                    .and_then(|row: sqlx::mysql::MySqlRow| row.get::<Option<String>, _>("prinuser"));

                                if current_prin.is_none() || current_prin.as_ref().unwrap().is_empty() {
                                    sqlx::query("UPDATE sign_docs SET prinuser = ? WHERE filename = ?")
                                        .bind(&username)
                                        .bind(&docfile_name)
                                        .execute(&mut *tx)
                                        .await
                                        .context("Ошибка обновления принимающего")?;

                                    info!("Обновлён документ в базе данных: {}, принимающий: {}", docfile_name, username);
                                }
                            } else {
                                // Проверяем, есть ли уже визирующий
                                let current_sign = sqlx::query("SELECT signuser FROM sign_docs WHERE filename = ? FOR UPDATE")
                                    .bind(&docfile_name)
                                    .fetch_optional(&mut *tx)
                                    .await
                                    .context("Ошибка получения визирующего")?
                                    .and_then(|row: sqlx::mysql::MySqlRow| row.get::<Option<String>, _>("signuser"));

                                if current_sign.is_none() || current_sign.as_ref().unwrap().is_empty() {
                                    sqlx::query("UPDATE sign_docs SET signuser = ? WHERE filename = ?")
                                        .bind(&username)
                                        .bind(&docfile_name)
                                        .execute(&mut *tx)
                                        .await
                                        .context("Ошибка обновления визирующего")?;

                                    info!("Обновлён документ в базе данных: {}, визирующий: {}", docfile_name, username);
                                }
                            }

                            // Фиксируем транзакцию
                            tx.commit().await.context("Ошибка завершения транзакции")?;
                        }

                        // Выходим из цикла попыток после успешной отправки
                        break;
                    },
                    Err(e) => {
                        error!("Ошибка при отправке документа (попытка {}/{}): {}",
                             attempt + 1, max_retries + 1, e);

                        // Продолжаем со следующей попыткой, если она есть
                    }
                },
                Err(_) => {
                    error!("Таймаут при отправке документа (попытка {}/{})",
                        attempt + 1, max_retries + 1);

                    // Продолжаем со следующей попыткой, если она есть
                }
            }
        }

        // После всех попыток проверяем, удалось ли отправить сообщение
        if !sent_successfully {
            // Отправляем только текстовое сообщение в качестве резервного варианта
            info!("Не удалось отправить документ после {} попыток, отправляем только текст", max_retries + 1);

            match real_bot.send_message(
                ChatId(tgid_i64),
                format!("{}\n\n⚠️ Не удалось отправить файл документа. Пожалуйста, обратитесь в техподдержку.", text_message)
            )
                .reply_markup(keyboard)
                .await {
                Ok(message) => {
                    info!("Отправлено текстовое сообщение вместо документа, ID сообщения: {}", message.id.0);

                    // Обновляем ID сообщения в базе данных
                    if human == "prin" {
                        models::update_message_id2(pool_ref, &docfile_name, message.id.0 as i64).await?;
                    } else {
                        models::update_message_id(pool_ref, &docfile_name, message.id.0 as i64).await?;
                    }
                },
                Err(e) => {
                    error!("Не удалось отправить даже текстовое сообщение: {}", e);
                }
            }
        }
    }

    // Возвращаем успешный ответ
    info!("Успешно обработан запрос на загрузку документа, возвращаем OK");
    Ok(HttpResponse::Ok().body("OK"))
}

// Обработчик для оповещений об изменениях документов
async fn handle_notification_upload(
    mut payload: Multipart,
    config: web::Data<Arc<config::Config>>,
    bot: web::Data<Bot>,
) -> Result<HttpResponse, AppError> {
    // Получаем текущее время с детализацией до миллисекунд
    let now = Local::now().format("%Y-%m-%d %H:%M:%S%.3f").to_string();
    info!("[{}] Получен запрос на оповещение о изменении документа", now);

    let mut document_link = String::new();
    // Директория для хранения файлов
    let doc_folder = &config.misc.doc_folder;

    // Данные документа
    let mut docfile_name = String::new();
    let mut document_type = String::new();
    let mut user_id = String::new();
    let mut author = String::new();
    let mut description = String::new();

    // Создаём директорию для документов, если она не существует
    if !Path::new(doc_folder).exists() {
        fs::create_dir_all(doc_folder).map_err(|e| {
            error!("[{}] Не удалось создать директорию: {}", now, e);
            anyhow::anyhow!("Не удалось создать директорию: {}", e)
        })?;
    }

    // Обрабатываем multipart/form-data запрос
    while let Some(item) = payload.next().await {
        let mut field = item.map_err(|e| {
            error!("[{}] Ошибка при обработке поля формы: {}", now, e);
            anyhow::anyhow!("Ошибка при обработке поля формы: {}", e)
        })?;

        let content_disposition = field.content_disposition();
        let field_name = content_disposition.get_name().unwrap_or("");

        info!("[{}] Обработка поля формы: {}", now, field_name);

        match field_name {
            "documentnotif" => {
                // Получаем имя файла и создаём путь для сохранения
                let filename = sanitize_filename::sanitize(
                    content_disposition
                        .get_filename()
                        .unwrap_or(&format!("notification_{}.pdf", Uuid::new_v4()))
                );
                docfile_name = filename.clone();
                let filepath = format!("{}{}", doc_folder, filename);
                info!("[{}] Сохранение файла оповещения: {}", now, filepath);

                // Создаём файл для сохранения
                let mut f = File::create(&filepath).map_err(|e| {
                    error!("[{}] Ошибка при создании файла: {}", now, e);
                    anyhow::anyhow!("Ошибка при создании файла: {}", e)
                })?;

                // Читаем данные файла и записываем в файл
                while let Some(chunk) = field.next().await {
                    let data = chunk.map_err(|e| {
                        error!("[{}] Ошибка при чтении данных: {}", now, e);
                        anyhow::anyhow!("Ошибка при чтении данных: {}", e)
                    })?;

                    f.write_all(&data).map_err(|e| {
                        error!("[{}] Ошибка при записи данных: {}", now, e);
                        anyhow::anyhow!("Ошибка при записи данных: {}", e)
                    })?;
                }
                info!("[{}] Файл оповещения успешно сохранен: {}", now, filepath);
            }
            "user" => {
                // Читаем ID пользователя для отправки
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля user: {}", e)
                    })?);
                }
                user_id = String::from_utf8(buffer).unwrap_or_default();
                info!("[{}] ID получателя оповещения: {}", now, user_id);
            }
            "document_type" => {
                // Читаем тип документа
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля document_type: {}", e)
                    })?);
                }
                document_type = String::from_utf8(buffer).unwrap_or_default();
                info!("[{}] Тип документа оповещения: {}", now, document_type);
            }
            "author" => {
                // Читаем автора изменений
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля author: {}", e)
                    })?);
                }
                author = String::from_utf8(buffer).unwrap_or_default();
                info!("[{}] Автор изменений: {}", now, author);
            }
            "description" => {
                // Читаем описание изменений
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля description: {}", e)
                    })?);
                }
                description = String::from_utf8(buffer).unwrap_or_default();
                info!("[{}] Описание изменений: {}", now, description);
            }
            "some_data" => {
                // Читаем ссылку
                let mut buffer = Vec::new();
                while let Some(chunk) = field.next().await {
                    buffer.extend_from_slice(&chunk.map_err(|e| {
                        anyhow::anyhow!("Ошибка при чтении поля some_data: {}", e)
                    })?);
                }
                let link = String::from_utf8(buffer).unwrap_or_default();
                info!("Получена ссылка: {}", link);

                // Сохраняем ссылку для использования в сообщении
                document_link = link;
            }
            _ => {
                // Игнорируем другие поля
                info!("[{}] Игнорируем неизвестное поле: {}", now, field_name);
                while let Some(_) = field.next().await {}
            }
        }
    }

    // Проверяем наличие обязательных полей
    if docfile_name.is_empty() {
        error!("[{}] Отсутствует обязательное поле: documentnotif", now);
        return Ok(HttpResponse::BadRequest().body("Отсутствует обязательное поле: documentnotif"));
    }

    // Генерируем уникальный идентификатор для этого уведомления
    let notification_id = format!("NOTIFICATION:{}:{}:{}", docfile_name, user_id, Utc::now().timestamp());

    // Используем семафор для ограничения одновременных отправок уведомлений
    lazy_static::lazy_static! {
      static ref NOTIFICATION_SEMAPHORE: tokio::sync::Semaphore = tokio::sync::Semaphore::new(2);
  }

    // Получаем разрешение семафора
    let _permit = NOTIFICATION_SEMAPHORE.acquire().await.expect("Ошибка получения разрешения семафора");

    // Если ID пользователя пустой, используем фиксированный ID
    // Фиксированный ID пользователя для отправки оповещений (можно изменить на нужный)
    if user_id.is_empty() {
        user_id = "6447145181".to_string(); // Пример ID пользователя
        info!("[{}] ID пользователя не указан, используем фиксированный ID: {}", now, user_id);
    }

    // Преобразуем строку ID в число
    let user_id_i64 = user_id.parse::<i64>().unwrap_or(0);
    if user_id_i64 <= 0 {
        error!("[{}] Некорректный ID пользователя: {}", now, user_id);
        return Ok(HttpResponse::BadRequest().body(format!("Некорректный ID пользователя: {}", user_id)));
    }

    // Формируем текст сообщения
    let mut text_message = format!(
        "📢 Уведомление о изменении документа\n\nТип документа: {}\n",
        document_type,
    );

    if !author.is_empty() {
        text_message.push_str(&format!("Автор изменений: {}\n", author));
    }

    if !document_link.is_empty() {
        text_message.push_str(&format!("\nСсылка для 1с:\n<code>{}</code>", document_link));
    }

    if !description.is_empty() {
        text_message.push_str(&format!("\nОписание изменений:\n{}", description));
    }

    // Проверка существования файла перед попыткой отправки
    let filepath = format!("{}{}", doc_folder, docfile_name);
    if !Path::new(&filepath).exists() {
        error!("[{}] Файл оповещения не найден: {}", now, filepath);
        return Ok(HttpResponse::BadRequest().body(format!("Файл не найден: {}", docfile_name)));
    }

    // Настройка для повторных попыток
    let max_retries = 1;
    let mut current_retry = 0;
    let base_delay_ms = 5000; // начальная задержка 5 секунд

    let real_bot = bot.as_ref().clone();

    // Цикл повторных попыток для отправки оповещения
    loop {
        info!("[{}] Попытка отправки оповещения #{}/{} пользователю ID: {}",
            now, current_retry + 1, max_retries, user_id_i64);

        // Проверяем существование файла перед каждой попыткой
        if !Path::new(&filepath).exists() {
            error!("[{}] Файл оповещения больше не существует: {}", now, filepath);
            break; // Выходим из цикла повторных попыток, если файл исчез
        }

        // Устанавливаем таймаут для отправки оповещения
        let timeout = tokio::time::timeout(
            tokio::time::Duration::from_secs(15),
            real_bot.send_document(
                ChatId(user_id_i64),
                InputFile::file(filepath.clone())
            )
                .caption(&text_message)
                .parse_mode(teloxide::types::ParseMode::Html)
        );

        match timeout.await {
            Ok(result) => {
                match result {
                    Ok(_) => {
                        info!("[{}] Оповещение успешно отправлено пользователю ID: {}", now, user_id_i64);
                        break; // Успешная отправка, выходим из цикла
                    },
                    Err(e) => {
                        error!("[{}] Ошибка при отправке оповещения (попытка {}/{}): {}",
                            now, current_retry + 1, max_retries, e);

                        // Увеличиваем счетчик попыток
                        current_retry += 1;

                        if current_retry >= max_retries {
                            // Все попытки исчерпаны, отправляем текстовое сообщение
                            info!("[{}] Все попытки отправки оповещения исчерпаны, отправляем только текст", now);

                            match real_bot.send_message(
                                ChatId(user_id_i64),
                                format!("{}\n\nПримечание: не удалось отправить файл документа после {} попыток.",
                                        text_message, max_retries)
                            ).parse_mode(teloxide::types::ParseMode::Html).await {
                                Ok(_) => info!("[{}] Отправлено текстовое оповещение без документа", now),
                                Err(text_err) => {
                                    error!("[{}] Ошибка при отправке текстового оповещения: {}", now, text_err);
                                    return Ok(HttpResponse::InternalServerError().body(format!("Ошибка при отправке оповещения: {}", e)));
                                }
                            }
                            break;
                        }

                        // Ждем перед следующей попыткой с экспоненциальной задержкой
                        let backoff = base_delay_ms * (2_u32.pow(current_retry as u32));
                        let jitter = rand::random::<u32>() % (backoff / 4);
                        let delay = backoff + jitter;

                        info!("[{}] Ожидание {} мс перед следующей попыткой отправки оповещения", now, delay);
                        tokio::time::sleep(tokio::time::Duration::from_millis(delay as u64)).await;
                    }
                }
            },
            Err(_) => {
                error!("[{}] Таймаут при отправке оповещения (попытка {}/{})",
                    now, current_retry + 1, max_retries);

                // Увеличиваем счетчик попыток
                current_retry += 1;

                if current_retry >= max_retries {
                    // Все попытки исчерпаны, отправляем текстовое сообщение
                    info!("[{}] Все попытки отправки оповещения исчерпаны из-за таймаутов, отправляем только текст", now);

                    match real_bot.send_message(
                        ChatId(user_id_i64),
                        format!("{}\n\n⚠️ Не удалось отправить файл из-за таймаута после {} попыток",
                                text_message, max_retries)
                    ).parse_mode(teloxide::types::ParseMode::Html).await {
                        Ok(_) => info!("[{}] Отправлено текстовое оповещение после таймаута", now),
                        Err(e) => {
                            error!("[{}] Ошибка при отправке текстового оповещения после таймаута: {}", now, e);
                            return Ok(HttpResponse::InternalServerError().body("Ошибка при отправке оповещения: таймаут"));
                        }
                    }
                    break;
                }

                // Ждем перед следующей попыткой с экспоненциальной задержкой
                let backoff = base_delay_ms * (2_u32.pow(current_retry as u32));
                let jitter = rand::random::<u32>() % (backoff / 4);
                let delay = backoff + jitter;

                info!("[{}] Ожидание {} мс перед следующей попыткой отправки оповещения", now, delay);
                tokio::time::sleep(tokio::time::Duration::from_millis(delay as u64)).await;
            }
        }
    }

    // Возвращаем успешный ответ
    info!("[{}] Запрос на оповещение успешно обработан", now);
    Ok(HttpResponse::Ok().body("OK"))
}

// Обработчик запроса статуса документа
async fn handle_document_status(
    query: web::Query<std::collections::HashMap<String, String>>,
    pool: web::Data<Arc<MySqlPool>>,
    req: HttpRequest, // Добавлен параметр запроса для логирования
) -> Result<HttpResponse, AppError> {
    // Получаем ссылку на пул базы данных
    let pool_ref = pool.get_ref().as_ref();

    // Получаем параметры из запроса
    let doctype = query.get("doctype").cloned().unwrap_or_default();
    let num = query.get("num").cloned().unwrap_or_default();

    info!("Запрос статуса документа (GET с параметрами): тип={}, номер={}, от={:?}",
         doctype, num, req.peer_addr());
    info!("Полные параметры запроса: {:?}", query);

    // Проверяем наличие обязательных параметров
    if doctype.is_empty() || num.is_empty() {
        error!("Отсутствуют обязательные параметры: doctype={}, num={}",
             if doctype.is_empty() { "отсутствует" } else { "присутствует" },
             if num.is_empty() { "отсутствует" } else { "присутствует" });
        return Ok(HttpResponse::BadRequest().body("Отсутствуют обязательные параметры: doctype и num"));
    }

    // Находим статус документа
    match models::find_document_status(pool_ref, &doctype, &num).await {
        Ok(Some(status)) => {
            info!("Статус документа: {}", status);
            Ok(HttpResponse::Ok().body(status))
        },
        Ok(None) => {
            warn!("Документ не найден: тип={}, номер={}", doctype, num);
            Ok(HttpResponse::Ok().body("Unknown data"))
        },
        Err(e) => {
            error!("Ошибка при поиске статуса документа: {}", e);
            Ok(HttpResponse::InternalServerError().body(format!("Error: {}", e)))
        }
    }
}

// Обработчик запроса списка документов
async fn handle_document_list(
    pool: web::Data<Arc<MySqlPool>>,
    req: HttpRequest, // Добавлен параметр запроса для логирования
) -> Result<HttpResponse, AppError> {
    // Получаем ссылку на пул базы данных
    let pool_ref = pool.get_ref().as_ref();

    info!("Запрос списка документов (GET без параметров) от: {:?}", req.peer_addr());

    // Получаем список документов из базы данных
    match models::get_documents_list(pool_ref).await {
        Ok(docs) => {
            // Преобразуем данные в формат, ожидаемый 1C
            let doc_list = DocumentList {
                docs: docs.iter().map(|doc| DocumentInfo {
                    doc_type: doc.r#type.clone(),
                    num: doc.num.clone().unwrap_or_default(),
                    author: doc.author.clone(),
                    status: doc.status.clone(),
                    signuser: doc.signuser.clone(),
                    signdate: doc.signdate,
                    filename: doc.filename.clone(),
                }).collect(),
            };

            // Сериализуем в JSON и возвращаем
            match serde_json::to_string(&doc_list) {
                Ok(json) => {
                    info!("Возвращен список документов: {} записей", doc_list.docs.len());
                    Ok(HttpResponse::Ok().content_type("application/json").body(json))
                },
                Err(e) => {
                    error!("Ошибка сериализации JSON: {}", e);
                    Ok(HttpResponse::InternalServerError().body(format!("Error: {}", e)))
                }
            }
        },
        Err(e) => {
            error!("Ошибка при получении списка документов: {}", e);
            Ok(HttpResponse::InternalServerError().body(format!("Error: {}", e)))
        }
    }
}

// Обработчик для статических файлов (документы)
async fn handle_static_files(
    req: HttpRequest,
    config: web::Data<Arc<config::Config>>,
) -> Result<HttpResponse, AppError> {
    // Получаем имя файла из URL
    let filename = req.match_info().get("filename").unwrap_or("");
    let filepath = format!("{}{}", config.misc.doc_folder, filename);

    info!("Запрос на получение файла: /docfiles/{} от: {:?}", filename, req.peer_addr());

    // Создаем ключ для отслеживания запроса файла
    let request_key = format!("FILE_REQUEST:{}:{}", filename, req.peer_addr().map_or("unknown".to_string(), |addr| addr.to_string()));

    // Используем семафор для ограничения одновременных загрузок файлов
    lazy_static::lazy_static! {
      static ref FILE_SEMAPHORE: tokio::sync::Semaphore = tokio::sync::Semaphore::new(5);
  }

    // Получаем разрешение семафора
    let _permit = FILE_SEMAPHORE.acquire().await.expect("Ошибка получения разрешения семафора");

    // Проверяем, существует ли файл
    if Path::new(&filepath).exists() {
        // Используем таймаут для чтения файла
        let file_read = tokio::time::timeout(
            tokio::time::Duration::from_secs(15),
            tokio::task::spawn_blocking(move || fs::read(&filepath))
        ).await;

        match file_read {
            Ok(result) => match result {
                Ok(Ok(data)) => {
                    info!("Отдан статический файл: {} (размер: {} байт)", filename, data.len());

                    // Определяем MIME-тип в зависимости от расширения файла
                    let content_type = match Path::new(filename).extension().and_then(|ext| ext.to_str()) {
                        Some("pdf") => "application/pdf",
                        Some("jpg") | Some("jpeg") => "image/jpeg",
                        Some("png") => "image/png",
                        Some("txt") => "text/plain",
                        _ => "application/octet-stream",
                    };

                    Ok(HttpResponse::Ok()
                        .content_type(content_type)
                        .body(data))
                },
                Ok(Err(e)) => {
                    error!("Ошибка чтения файла {}: {}", filename, e);
                    Ok(HttpResponse::InternalServerError().body(format!("Error reading file: {}", e)))
                },
                Err(e) => {
                    error!("Ошибка в задаче чтения файла {}: {}", filename, e);
                    Ok(HttpResponse::InternalServerError().body("Error in file reading task"))
                }
            },
            Err(_) => {
                error!("Таймаут при чтении файла: {}", filename);
                Ok(HttpResponse::RequestTimeout().body("Тайм-аут при чтении файла"))
            }
        }
    } else {
        warn!("Файл не найден: {}", filename);
        Ok(HttpResponse::NotFound().body("File not found"))
    }
}

// Основная функция запуска веб-сервера
pub async fn server_main(
    pool: Arc<MySqlPool>,
    config: Arc<config::Config>,
    bot: Bot,
) -> Result<(), anyhow::Error> {
    // Клонируем данные для использования в замыкании
    let pool_clone = pool.clone();
    let config_clone = config.clone();
    let bot_clone = bot.clone();

    // Создаем таблицы для кеширования при необходимости - ИСПРАВЛЕННЫЙ КОД
    info!("Создание таблиц для кеширования");

    // Создаем таблицу request_cache отдельным запросом
    match sqlx::query(r#"
      CREATE TABLE IF NOT EXISTS request_cache (
          id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
          request_key VARCHAR(255) NOT NULL,
          created_at DATETIME NOT NULL,
          INDEX idx_request_key (request_key),
          INDEX idx_created_at (created_at)
      )
  "#).execute(pool.as_ref()).await {
        Ok(_) => info!("Таблица request_cache создана или уже существует"),
        Err(e) => warn!("Ошибка при создании таблицы request_cache: {}", e),
    }

    // Добавляем небольшую паузу перед созданием второй таблицы
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // Создаем таблицу message_log базовую структуру
    match sqlx::query(r#"
      CREATE TABLE IF NOT EXISTS message_log (
          id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
          message_key VARCHAR(255) NOT NULL,
          sent_at DATETIME NOT NULL
      )
  "#).execute(pool.as_ref()).await {
        Ok(_) => {
            info!("Базовая структура таблицы message_log создана");

            // Добавляем индексы отдельными запросами
            match sqlx::query("CREATE INDEX IF NOT EXISTS idx_message_key ON message_log (message_key)")
                .execute(pool.as_ref()).await
            {
                Ok(_) => info!("Индекс idx_message_key создан или уже существует"),
                Err(e) => warn!("Ошибка при создании индекса idx_message_key: {}", e),
            }

            match sqlx::query("CREATE INDEX IF NOT EXISTS idx_sent_at ON message_log (sent_at)")
                .execute(pool.as_ref()).await
            {
                Ok(_) => info!("Индекс idx_sent_at создан или уже существует"),
                Err(e) => warn!("Ошибка при создании индекса idx_sent_at: {}", e),
            }
        },
        Err(e) => warn!("Ошибка при создании таблицы message_log: {}", e),
    }

    // Запускаем периодическую очистку кеша
    let cleanup_pool = pool.clone();
    tokio::spawn(async move {
        let cleanup_interval = tokio::time::Duration::from_secs(3600); // Каждый час
        let mut interval = tokio::time::interval(cleanup_interval);

        loop {
            interval.tick().await;
            info!("Запуск очистки устаревших записей в кеше");

            // Удаляем устаревшие записи из request_cache
            if let Err(e) = sqlx::query("DELETE FROM request_cache WHERE created_at < DATE_SUB(NOW(), INTERVAL 1 DAY)")
                .execute(cleanup_pool.as_ref())
                .await
            {
                warn!("Ошибка при очистке request_cache: {}", e);
            }

            // Удаляем устаревшие записи из message_log
            if let Err(e) = sqlx::query("DELETE FROM message_log WHERE sent_at < DATE_SUB(NOW(), INTERVAL 1 DAY)")
                .execute(cleanup_pool.as_ref())
                .await
            {
                warn!("Ошибка при очистке message_log: {}", e);
            }
        }
    });

    info!("Запуск веб-сервера на 0.0.0.0:1080");

    // Запускаем HTTP-сервер
    HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(pool_clone.clone()))
            .app_data(web::Data::new(config_clone.clone()))
            .app_data(web::Data::new(bot_clone.clone()))
            // Добавляем увеличенные лимиты для тела запроса и заголовков
            .app_data(web::PayloadConfig::new(1024 * 1024 * 10)) // 10MB для тела запроса
            // Настраиваем специфичные параметры для клиентских HTTP-запросов
            .app_data(
                web::JsonConfig::default()
                    .limit(1024 * 1024 * 10) // 10MB для JSON-данных
                    .error_handler(|err, _req| {
                        error!("Ошибка JSON: {}", err);
                        actix_web::error::InternalError::from_response(
                            err, HttpResponse::BadRequest().body("Ошибка в формате данных")
                        ).into()
                    })
            )
            // Добавляем middleware для логирования всех запросов
            .wrap(RequestLogger)
            .wrap(middleware::Logger::new("%t [%D ms] %a \"%r\" %s %b \"%{Referer}i\" \"%{User-Agent}i\" %T"))
            // Корневой маршрут для проверки работоспособности
            .route("/", web::get().to(handle_root))
            // Универсальный обработчик для совместимости с Python
            .route("/", web::post().to(handle_document_upload))
            .route("/", web::get().to(handle_document_list))
            // Те же маршруты, но также доступны через /app
            .service(
                web::scope("/app")
                    .route("", web::post().to(handle_universal))
                    .route("", web::get().to(handle_universal))
            )
            // Статические файлы
            .service(
                web::scope("/docfiles")
                    .route("/{filename:.*}", web::get().to(handle_static_files))
            )
            // Обработчик ошибок HTTP-запросов
            .wrap_fn(|req, srv| {
                let fut = srv.call(req);
                async move {
                    match fut.await {
                        Ok(res) => Ok(res),
                        Err(e) => {
                            warn!("Ошибка обработки HTTP-запроса: {}", e);
                            // Возвращаем ошибку
                            Err(e)  // Просто возвращаем ошибку, чтобы её обработали стандартные обработчики
                        }
                    }
                }
            })
    })
        .client_request_timeout(std::time::Duration::from_secs(60)) // Увеличиваем таймаут клиентских запросов
        .client_disconnect_timeout(std::time::Duration::from_secs(5))
        .keep_alive(std::time::Duration::from_secs(30))
        .bind("0.0.0.0:1080")?
        .run()
        .await?;

    Ok(())
}