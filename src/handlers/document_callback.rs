use teloxide::{
    prelude::*,
    types::{
        InputFile, MessageId, InlineKeyboardMarkup,
        InlineKeyboardButton, ChatId
    }
};
use sqlx::mysql::MySqlPool;
use sqlx::Row;
use anyhow::{Result, Context};
use std::sync::Arc;
use log::{info, warn, error};
use chrono::Utc;
use std::collections::HashMap;
use tokio::sync::Mutex;
use std::time::SystemTime;

use crate::config;
use crate::models;

// Структура для отслеживания недавно обработанных колбэков
#[derive(Clone)]
struct CallbackEntry {
    timestamp: SystemTime,
}

// Глобальное хранилище для обработанных колбэков
type CallbackCache = Arc<Mutex<HashMap<String, CallbackEntry>>>;

// Время в секундах, в течение которого колбэк считается дублем
const DEBOUNCE_SECONDS: u64 = 30;

// Очистка старых записей в кеше колбэков
async fn cleanup_callback_cache(cache: &CallbackCache) {
    let now = SystemTime::now();
    let mut cache = cache.lock().await;

    cache.retain(|_, entry| {
        match now.duration_since(entry.timestamp) {
            Ok(duration) => duration.as_secs() < 60, // Храним записи не более 60 секунд
            Err(_) => false, // В случае ошибки (например, если время системы изменилось) удаляем запись
        }
    });
}

// Функция для отправки сообщения в тему группы
async fn send_message_to_topic(
    bot: &Bot,
    chat_id: ChatId,
    message_thread_id: i64,
    text: &str,
    keyboard: Option<InlineKeyboardMarkup>,
) -> Result<teloxide::types::Message> {
    let mut message_request = bot.send_message(chat_id, text);

    // Используем message_thread_id только если он больше 0
    if message_thread_id > 0 {
        message_request = message_request.message_thread_id(message_thread_id as i32);
    }

    if let Some(kb) = keyboard {
        message_request = message_request.reply_markup(kb);
    }

    message_request.await.context("Ошибка отправки сообщения в тему")
}

// Функция для отправки документа в тему группы
async fn send_document_to_topic(
    bot: &Bot,
    chat_id: ChatId,
    message_thread_id: i64,
    document: InputFile,
    caption: Option<String>,
) -> Result<teloxide::types::Message> {
    let mut document_request = bot.send_document(chat_id, document);

    // Используем message_thread_id только если он больше 0
    if message_thread_id > 0 {
        document_request = document_request.message_thread_id(message_thread_id as i32);
    }

    if let Some(cap) = caption {
        document_request = document_request.caption(cap);
    }

    document_request.await.context("Ошибка отправки документа в тему")
}

// Функция для отправки длинного текста в тему по частям
async fn send_long_message_to_topic(
    bot: &Bot,
    chat_id: ChatId,
    message_thread_id: i64,
    text: &str,
    keyboard: Option<InlineKeyboardMarkup>,
) -> Result<teloxide::types::Message> {
    const MAX_MESSAGE_LENGTH: usize = 4090;

    if text.len() <= MAX_MESSAGE_LENGTH {
        return send_message_to_topic(bot, chat_id, message_thread_id, text, keyboard).await;
    }

    // Разбиваем на части
    let mut parts = Vec::new();
    let mut current_pos = 0;

    while current_pos < text.len() {
        let end_pos = std::cmp::min(current_pos + MAX_MESSAGE_LENGTH, text.len());
        let mut part_end = end_pos;

        if part_end < text.len() {
            if let Some(newline_pos) = text[current_pos..end_pos].rfind('\n') {
                part_end = current_pos + newline_pos + 1;
            } else if let Some(period_pos) = text[current_pos..end_pos].rfind(". ") {
                part_end = current_pos + period_pos + 2;
            } else if let Some(space_pos) = text[current_pos..end_pos].rfind(' ') {
                part_end = current_pos + space_pos;
            }
        }

        let part = &text[current_pos..part_end];
        parts.push(part);
        current_pos = part_end;
    }

    let mut last_message = None;

    for (i, part) in parts.iter().enumerate() {
        let is_last = i == parts.len() - 1;
        let kb = if is_last { keyboard.clone() } else { None };

        let message = send_message_to_topic(bot, chat_id, message_thread_id, part, kb).await?;
        last_message = Some(message);

        if !is_last {
            tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
        }
    }

    last_message.ok_or_else(|| anyhow::anyhow!("Не удалось отправить ни одной части сообщения"))
}

// Функция для отправки длинного текста по частям (обычная версия)
async fn send_long_message(
    bot: &Bot,
    chat_id: ChatId,
    text: &str,
    keyboard: Option<InlineKeyboardMarkup>,
) -> Result<teloxide::types::Message> {
    const MAX_MESSAGE_LENGTH: usize = 4090; // Оставляем немного запаса

    if text.len() <= MAX_MESSAGE_LENGTH {
        // Если текст короткий, отправляем как обычно
        let mut message_request = bot.send_message(chat_id, text);
        if let Some(kb) = keyboard {
            message_request = message_request.reply_markup(kb);
        }
        return message_request.await.context("Ошибка отправки сообщения");
    }

    // Если текст длинный, разбиваем на части
    let mut parts = Vec::new();
    let mut current_pos = 0;

    while current_pos < text.len() {
        let end_pos = std::cmp::min(current_pos + MAX_MESSAGE_LENGTH, text.len());
        let mut part_end = end_pos;

        // Пытаемся найти хорошее место для разрыва (конец предложения или абзаца)
        if part_end < text.len() {
            if let Some(newline_pos) = text[current_pos..end_pos].rfind('\n') {
                part_end = current_pos + newline_pos + 1;
            } else if let Some(period_pos) = text[current_pos..end_pos].rfind(". ") {
                part_end = current_pos + period_pos + 2;
            } else if let Some(space_pos) = text[current_pos..end_pos].rfind(' ') {
                part_end = current_pos + space_pos;
            }
        }

        let part = &text[current_pos..part_end];
        parts.push(part);
        current_pos = part_end;
    }

    let mut last_message = None;

    for (i, part) in parts.iter().enumerate() {
        let is_last = i == parts.len() - 1;
        let mut message_request = bot.send_message(chat_id, *part);

        // Добавляем клавиатуру только к последнему сообщению (клонируем, чтобы избежать move)
        if is_last {
            if let Some(ref kb) = keyboard {
                message_request = message_request.reply_markup(kb.clone());
            }
        }

        let message = message_request.await.context("Ошибка отправки части сообщения")?;
        last_message = Some(message);

        // Небольшая задержка между сообщениями
        if !is_last {
            tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
        }
    }

    last_message.ok_or_else(|| anyhow::anyhow!("Не удалось отправить ни одной части сообщения"))
}

// Функция для получения описания документа для группы снабжения
async fn get_snab_description(
    db_pool: &MySqlPool,
    doc: &models::Docs,
) -> String {
    match sqlx::query("SELECT cont, signuser, prinuser FROM sign_docs WHERE filename = ?")
        .bind(&doc.filename)
        .fetch_optional(db_pool)
        .await {
        Ok(Some(row)) => {
            let content = row.get::<Option<String>, _>("cont").unwrap_or_default();
            let signuser = row.get::<Option<String>, _>("signuser").unwrap_or_default();
            let prinuser = row.get::<Option<String>, _>("prinuser").unwrap_or_default();

            // Формируем строки с ролями
            let mut approval_info = String::new();

            if !signuser.is_empty() {
                approval_info.push_str(&format!("Виз.лицо ✅ {}\n", signuser));
            }

            if !prinuser.is_empty() {
                approval_info.push_str(&format!("Зав.склад ✅ {}\n", prinuser));
            }

            if !content.is_empty() {
                let content_text = content.replace(";", "\n");
                format!(
                    "Поступила новая заявка на приобретение.\nАвтор документа: {}\nПолностью подписана\n\n{}\nСодержание:\n{}",
                    doc.author,
                    approval_info.trim(),
                    content_text
                )
            } else {
                format!(
                    "Поступила новая заявка на приобретение.\nАвтор документа: {}\nПолностью подписана\n\n{}",
                    doc.author,
                    approval_info.trim()
                )
            }
        },
        _ => {
            format!(
                "Поступила новая заявка на приобретение.\nАвтор документа: {}\nПолностью подписана",
                doc.author
            )
        }
    }
}

// Функция для обработки колбэков документов
pub async fn handle_document_callback(
    bot: Bot,
    q: CallbackQuery,
    pool: Arc<MySqlPool>,
    config: Arc<config::Config>,
) -> Result<()> {
    // Инициализируем кеш колбэков, если он еще не существует
    lazy_static::lazy_static! {
        static ref CALLBACK_CACHE: CallbackCache = Arc::new(Mutex::new(HashMap::new()));
    }

    // Периодически очищаем кеш от старых записей
    cleanup_callback_cache(&CALLBACK_CACHE).await;

    // Получаем прямую ссылку на пул базы данных для использования с моделями
    let db_pool = pool.as_ref();

    if let Some(data) = &q.data {
        // Разбираем данные колбэка
        let parts: Vec<&str> = data.split('/').collect();

        if parts.len() >= 3 && parts[0] == "document" {
            let action = parts[1];
            let filename = parts[2];
            let user_id = q.from.id.0 as i64;

            // Создаем уникальный ключ для этого колбэка
            let cache_key = format!("{}:{}:{}:{}", user_id, action, filename, q.id);

            // Проверяем, был ли этот колбэк недавно обработан
            let mut is_duplicate = false;
            {
                let mut cache = CALLBACK_CACHE.lock().await;
                if let Some(entry) = cache.get(&cache_key) {
                    match SystemTime::now().duration_since(entry.timestamp) {
                        Ok(duration) => {
                            if duration.as_secs() < DEBOUNCE_SECONDS {
                                is_duplicate = true;
                                info!("Обнаружен дублирующийся колбэк: {}, пропускаем", cache_key);
                            }
                        },
                        Err(_) => {},
                    }
                }

                // Если не дубликат, добавляем в кеш
                if !is_duplicate {
                    cache.insert(cache_key.clone(), CallbackEntry { timestamp: SystemTime::now() });
                }
            }

            // Если это дубликат, просто отвечаем на колбэк без обработки
            if is_duplicate {
                bot.answer_callback_query(q.id.clone())
                    .text("Ваш запрос уже обрабатывается")
                    .await
                    .context("Ошибка ответа на callback query")?;
                return Ok(());
            }

            info!("Обработка действия с документом: действие={}, файл={}, пользователь={}",
                  action, filename, user_id);

            // Получаем имя пользователя
            let username = models::find_user(db_pool, user_id)
                .await
                .context("Ошибка при поиске пользователя")?
                .unwrap_or_else(|| "Неизвестный".to_string());

            // Получаем информацию о документе
            let document = models::get_document_by_filename(db_pool, filename)
                .await
                .context("Ошибка при получении документа")?;

            if let Some(doc) = document {
                // Начинаем транзакцию для обновления документа
                let mut transaction = pool.begin().await.context("Ошибка начала транзакции")?;

                // Обрабатываем действие
                match action {
                    "yes" => {
                        // Пользователь одобрил документ
                        let current_time = Utc::now().timestamp();

                        // ПОЛУЧАЕМ ВСЕ АКТУАЛЬНЫЕ ДАННЫЕ ИЗ БД
                        let current_doc = sqlx::query("SELECT status, signuser, prinuser FROM sign_docs WHERE filename = ?")
                            .bind(&doc.filename)
                            .fetch_one(&mut *transaction)
                            .await
                            .context("Ошибка получения актуальных данных документа")?;

                        let current_status = current_doc.get::<String, _>("status");
                        let current_signuser = current_doc.get::<Option<String>, _>("signuser");
                        let current_prinuser = current_doc.get::<Option<String>, _>("prinuser");

                        // ИСПРАВЛЕНИЕ: Детальное логирование для ВСЕХ документов
                        info!("=== ДЕТАЛЬНОЕ ЛОГИРОВАНИЕ ===");
                        info!("Документ: {} (тип: {})", doc.filename, doc.r#type);
                        info!("Пользователь: {}", username);
                        info!("Актуальный статус в БД: {}", current_status);
                        info!("Актуальный signuser в БД: {:?}", current_signuser);
                        info!("Актуальный prinuser в БД: {:?}", current_prinuser);

                        // НОВАЯ ЛОГИКА ТОЛЬКО ДЛЯ ЗАЯВОК
                        if matches!(doc.r#type.as_str(), "zayavka" | "zayavka-asu") {
                            // Определяем роль пользователя используя АКТУАЛЬНЫЕ данные
                            let user_role = match current_status.as_ref() {
                                "unsigned" => {
                                    // При первой подписи проверяем, может ли пользователь быть viz или prin
                                    if let Some(ref signuser) = current_signuser {
                                        if !signuser.is_empty() && signuser == &username {
                                            info!("Первая подпись: пользователь {} подписывает как viz", username);
                                            "viz"
                                        } else if let Some(ref prinuser) = current_prinuser {
                                            if !prinuser.is_empty() && prinuser == &username {
                                                info!("Первая подпись: пользователь {} подписывает как prin", username);
                                                "prin"
                                            } else {
                                                // ИСПРАВЛЕНИЕ: попробуем установить пользователя как принимающего
                                                info!("Пользователь {} не найден ни как viz ни как prin, устанавливаем как prin", username);
                                                "prin_fallback"
                                            }
                                        } else {
                                            info!("Пользователь {} не найден ни как viz ни как prin, устанавливаем как prin", username);
                                            "prin_fallback"
                                        }
                                    } else if let Some(ref prinuser) = current_prinuser {
                                        if !prinuser.is_empty() && prinuser == &username {
                                            info!("Первая подпись: пользователь {} подписывает как prin", username);
                                            "prin"
                                        } else {
                                            info!("Пользователь {} не найден как prin, устанавливаем как viz", username);
                                            "viz_fallback"
                                        }
                                    } else {
                                        // Ни signuser, ни prinuser не заданы - определяем автоматически
                                        info!("Ни signuser ни prinuser не заданы, устанавливаем пользователя {} как viz", username);
                                        "viz_fallback"
                                    }
                                },
                                "signed" => {
                                    // Документ подписан как viz, теперь нужна подпись как prin
                                    if let Some(ref prinuser) = current_prinuser {
                                        if !prinuser.is_empty() && prinuser == &username {
                                            info!("Вторая подпись: документ signed, пользователь {} подписывает как prin", username);
                                            "prin"
                                        } else {
                                            info!("Документ signed, но пользователь {} не совпадает с prinuser {:?}, устанавливаем как prin", username, prinuser);
                                            "prin_fallback"
                                        }
                                    } else {
                                        info!("Документ signed, но prinuser не указан, устанавливаем пользователя {} как prin", username);
                                        "prin_fallback"
                                    }
                                },
                                "upsigned" => {
                                    // Документ подписан как prin, теперь нужна подпись как viz
                                    if let Some(ref signuser) = current_signuser {
                                        if !signuser.is_empty() && signuser == &username {
                                            info!("Вторая подпись: документ upsigned, пользователь {} подписывает как viz", username);
                                            "viz"
                                        } else {
                                            info!("Документ upsigned, но пользователь {} не совпадает с signuser {:?}, устанавливаем как viz", username, signuser);
                                            "viz_fallback"
                                        }
                                    } else {
                                        info!("Документ upsigned, но signuser не указан, устанавливаем пользователя {} как viz", username);
                                        "viz_fallback"
                                    }
                                },
                                _ => {
                                    info!("Неожиданный статус для определения роли: {}", current_status);
                                    "unknown"
                                }
                            };

                            info!("Определенная роль: {}", user_role);
                            info!("Переход статуса: {} + {} = ?", current_status, user_role);

                            // Определяем новый статус для заявок
                            let new_status = match (current_status.as_ref(), user_role) {
                                ("unsigned", "viz") => {
                                    info!("Случай: unsigned + viz = signed");
                                    "signed"
                                },
                                ("unsigned", "viz_fallback") => {
                                    info!("Случай: unsigned + viz_fallback = signed (устанавливаем signuser)");
                                    // Обновляем signuser
                                    sqlx::query("UPDATE sign_docs SET signuser = ? WHERE filename = ?")
                                        .bind(&username)
                                        .bind(&doc.filename)
                                        .execute(&mut *transaction)
                                        .await
                                        .context("Ошибка обновления signuser для fallback")?;
                                    "signed"
                                },
                                ("unsigned", "prin") => {
                                    info!("Случай: unsigned + prin = upsigned");
                                    "upsigned"
                                },
                                ("unsigned", "prin_fallback") => {
                                    info!("Случай: unsigned + prin_fallback = upsigned (устанавливаем prinuser)");
                                    // Обновляем prinuser
                                    sqlx::query("UPDATE sign_docs SET prinuser = ? WHERE filename = ?")
                                        .bind(&username)
                                        .bind(&doc.filename)
                                        .execute(&mut *transaction)
                                        .await
                                        .context("Ошибка обновления prinuser для fallback")?;
                                    "upsigned"
                                },
                                ("signed", "prin") => {
                                    info!("Случай: signed + prin = signedall");
                                    "signedall"
                                },
                                ("signed", "prin_fallback") => {
                                    info!("Случай: signed + prin_fallback = signedall (устанавливаем prinuser)");
                                    // Обновляем prinuser
                                    sqlx::query("UPDATE sign_docs SET prinuser = ? WHERE filename = ?")
                                        .bind(&username)
                                        .bind(&doc.filename)
                                        .execute(&mut *transaction)
                                        .await
                                        .context("Ошибка обновления prinuser для fallback")?;
                                    "signedall"
                                },
                                ("upsigned", "viz") => {
                                    info!("Случай: upsigned + viz = signedall");
                                    "signedall"
                                },
                                ("upsigned", "viz_fallback") => {
                                    info!("Случай: upsigned + viz_fallback = signedall (устанавливаем signuser)");
                                    // Обновляем signuser
                                    sqlx::query("UPDATE sign_docs SET signuser = ? WHERE filename = ?")
                                        .bind(&username)
                                        .bind(&doc.filename)
                                        .execute(&mut *transaction)
                                        .await
                                        .context("Ошибка обновления signuser для fallback")?;
                                    "signedall"
                                },
                                ("signedall", _) => {
                                    info!("Заявка уже подписана всеми: {}", doc.filename);
                                    bot.answer_callback_query(q.id.clone())
                                        .text("Заявка уже подписана всеми")
                                        .await
                                        .context("Ошибка ответа на callback query")?;
                                    transaction.commit().await.context("Ошибка завершения транзакции")?;
                                    return Ok(());
                                },
                                (status, role) => {
                                    warn!("НЕОЖИДАННАЯ КОМБИНАЦИЯ: статус='{}', роль='{}'", status, role);
                                    bot.answer_callback_query(q.id.clone())
                                        .text("Ошибка обработки подписи заявки")
                                        .await
                                        .context("Ошибка ответа на callback query")?;
                                    transaction.commit().await.context("Ошибка завершения транзакции")?;
                                    return Ok(());
                                }
                            };

                            info!("ИТОГОВЫЙ новый статус: {}", new_status);
                            info!("================================");

                            // Обновляем статус заявки
                            sqlx::query("UPDATE sign_docs SET status = ?, signdate = ? WHERE filename = ?")
                                .bind(&new_status)
                                .bind(current_time)
                                .bind(&doc.filename)
                                .execute(&mut *transaction)
                                .await
                                .context("Ошибка обновления статуса заявки")?;

                            info!("Заявка подписана: {}, пользователь: {}, роль: {}, старый_статус: {}, новый_статус: {}",
                                  doc.filename, username, user_role, current_status, new_status);

                            // Фиксируем транзакцию
                            transaction.commit().await.context("Ошибка завершения транзакции")?;

                            // Обновляем сообщение с новым статусом
                            if let Some(message) = q.message.clone() {
                                if let Some(msgid) = doc.msgid {
                                    let status_text = match new_status.as_ref() {
                                        "signed" => format!("Заявка: {} \nСтатус: ✅ Подписана визирующим \nПодписал: {}", doc.filename, username),
                                        "upsigned" => format!("Заявка: {} \nСтатус: ✅ Принята \nПринял: {}", doc.filename, username),
                                        "signedall" => format!("Заявка: {} \nСтатус: ✅ Полностью подписана \nГотова к обработке", doc.filename),
                                        _ => format!("Заявка: {} \nСтатус: ✅ Подписана \nПодписал: {}", doc.filename, username)
                                    };

                                    match bot.edit_message_caption(
                                        message.chat.id,
                                        MessageId((msgid as u32).try_into().unwrap_or(0))
                                    )
                                        .caption(status_text)
                                        .parse_mode(teloxide::types::ParseMode::Html)
                                        .reply_markup(InlineKeyboardMarkup::default())
                                        .await {
                                        Ok(_) => info!("Обновлена подпись сообщения с ID: {}", msgid),
                                        Err(e) => warn!("Не удалось обновить подпись сообщения: {}", e),
                                    }
                                }
                            }

                            // Отправляем в группу снабжения ТОЛЬКО при полном подписании (signedall)
                            if new_status == "signedall" {
                                let snabgroup = config.misc.snabgroup;
                                let new_topic_id = config.misc.snabgroup_new_topic;
                                let filepath = format!("{}{}", config.misc.doc_folder, doc.filename);

                                // Отправка документа в группу снабжения в тему для новых заявок
                                match send_document_to_topic(
                                    &bot,
                                    ChatId(snabgroup),
                                    new_topic_id,
                                    InputFile::file(filepath.clone()),
                                    None
                                ).await {
                                    Ok(_) => info!("Заявка отправлена в группу снабжения (тема новых) после полного подписания: {}", doc.filename),
                                    Err(e) => warn!("Ошибка при отправке заявки в группу снабжения: {}", e),
                                }

                                // Создание клавиатуры с кнопкой "Выполнено"
                                let keyboard = InlineKeyboardMarkup::new([
                                    [
                                        InlineKeyboardButton::callback(
                                            "✅ Выполнено",
                                            format!("document/done/{}", doc.filename)
                                        ),
                                    ],
                                ]);

                                // Получаем описание для группы снабжения
                                let description_for_snab = get_snab_description(db_pool, &doc).await;

                                // Отправка сообщения с клавиатурой в тему для новых заявок
                                match send_long_message_to_topic(
                                    &bot,
                                    ChatId(snabgroup),
                                    new_topic_id,
                                    &description_for_snab,
                                    Some(keyboard)
                                ).await {
                                    Ok(msg) => {
                                        models::update_message_id2(
                                            db_pool,
                                            &doc.filename,
                                            msg.id.0 as i64
                                        ).await.context("Ошибка обновления ID сообщения")?;
                                        info!("Отправлено сообщение в группу снабжения (тема новых), ID: {}", msg.id.0);
                                    },
                                    Err(e) => warn!("Ошибка при отправке сообщения в группу снабжения: {}", e),
                                }
                            }

                            // Уведомляем автора документа
                            if !doc.author.is_empty() {
                                if let Ok(Some(author_tgid)) = models::find_user_tgid_by_name(db_pool, &doc.author).await {
                                    if user_id != author_tgid {
                                        let notification_text = match new_status.as_ref() {
                                            "signed" => format!("✅ Ваша заявка подписана визирующим {}", username),
                                            "upsigned" => format!("✅ Ваша заявка принята {}", username),
                                            "signedall" => "✅ Ваша заявка полностью подписана и отправлена в обработку".to_string(),
                                            _ => format!("✅ Ваша заявка подписана {}", username)
                                        };

                                        match bot.send_message(ChatId(author_tgid), notification_text).await {
                                            Ok(_) => info!("Отправлено уведомление автору заявки: {}", author_tgid),
                                            Err(e) => warn!("Ошибка при отправке уведомления автору: {}", e),
                                        }
                                    }
                                }
                            }

                        } else {
                            // === СУЩЕСТВУЮЩАЯ ЛОГИКА ДЛЯ ВСЕХ ОСТАЛЬНЫХ ТИПОВ ДОКУМЕНТОВ (включая zakaz) ===
                            info!("================================");

                            // Проверяем текущий статус документа
                            if doc.status == "signed" {
                                info!("Документ уже был подписан: {}", doc.filename);

                                // Выполняем только ответ на колбэк
                                bot.answer_callback_query(q.id.clone())
                                    .text("Документ уже подписан")
                                    .await
                                    .context("Ошибка ответа на callback query")?;

                                // Завершаем транзакцию и выходим
                                transaction.commit().await.context("Ошибка завершения транзакции")?;
                                return Ok(());
                            }

                            // Обновляем статус документа в текущей транзакции
                            sqlx::query("UPDATE sign_docs SET status = ?, signdate = ? WHERE filename = ?")
                                .bind("signed")
                                .bind(current_time)
                                .bind(&doc.filename)
                                .execute(&mut *transaction)
                                .await
                                .context("Ошибка обновления статуса")?;

                            // Получаем текущего signuser, используя reference pattern
                            let sign_user = doc.signuser.as_ref().map(|s| s.as_str()).unwrap_or("Неизвестный");

                            // Обновляем signuser только если он не задан или обновляется
                            if sign_user == "Неизвестный" || sign_user != username {
                                sqlx::query("UPDATE sign_docs SET signuser = ? WHERE filename = ?")
                                    .bind(&username)
                                    .bind(&doc.filename)
                                    .execute(&mut *transaction)
                                    .await
                                    .context("Ошибка обновления визирующего")?;

                                info!("Документ подписан: {}, визирующий: {}", doc.filename, username);
                            } else {
                                info!("Документ подписан: {}, визирующий остался прежним: {}",
                                     doc.filename, sign_user);
                            }

                            // Фиксируем транзакцию
                            transaction.commit().await.context("Ошибка завершения транзакции")?;

                            // Удаляем исходное сообщение с безопасным преобразованием
                            if let Some(message) = q.message.clone() {
                                if let Some(msgid) = doc.msgid {
                                    // Для сообщений с документами нужно редактировать подпись
                                    match bot.edit_message_caption(
                                        message.chat.id,
                                        MessageId((msgid as u32).try_into().unwrap_or(0))
                                    )
                                        .caption(format!("Документ: {} \nСтатус: ✅ Подписан \nПодписал: {}", doc.filename, username))
                                        .parse_mode(teloxide::types::ParseMode::Html)
                                        .reply_markup(InlineKeyboardMarkup::default()) // Убираем кнопки
                                        .await {
                                        Ok(_) => info!("Обновлена подпись сообщения с ID: {}", msgid),
                                        Err(e) => {
                                            warn!("Не удалось обновить подпись сообщения: {}", e);
                                            // Резервная отправка нового сообщения только в случае ошибки
                                            let text = format!("Документ: {} \nСтатус: ✅ Подписан \nПодписал: {}", doc.filename, username);
                                            match bot.send_message(message.chat.id, text).await {
                                                Ok(_) => info!("Отправлено резервное сообщение"),
                                                Err(e2) => warn!("Не удалось отправить резервное сообщение: {}", e2),
                                            }
                                        }
                                    }
                                }
                            }

                            // Безопасное преобразование tgid визирующего
                            let tgid_i64 = doc.tgid.as_deref()
                                .and_then(|id_str| id_str.parse::<i64>().ok())
                                .unwrap_or(0);

                            if user_id != 0 && user_id != tgid_i64 {
                                let filepath = format!("{}{}", config.misc.doc_folder, doc.filename);
                                match bot.send_document(
                                    ChatId(user_id),
                                    InputFile::file(filepath)
                                )
                                    .caption(format!("Подписан {} ✅", username))
                                    .await {
                                    Ok(_) => info!("Отправлено подтверждение визирующему: {}", user_id),
                                    Err(e) => warn!("Ошибка при отправке подтверждения: {}", e),
                                }
                            }

                            // Отправляем уведомление автору документа
                            if !doc.author.is_empty() {
                                if let Ok(Some(author_tgid)) = models::find_user_tgid_by_name(db_pool, &doc.author).await {
                                    // Проверяем, не является ли автор визирующим по Telegram ID
                                    if user_id != author_tgid {
                                        let filepath = format!("{}{}", config.misc.doc_folder, doc.filename);
                                        match bot.send_document(
                                            ChatId(author_tgid),
                                            InputFile::file(filepath)
                                        )
                                            .caption(format!("✅ Документ утвержден\nПодписал: {}", username))
                                            .await {
                                            Ok(_) => info!("Отправлено уведомление автору: {}", author_tgid),
                                            Err(e) => warn!("Ошибка при отправке уведомления автору: {}", e),
                                        }
                                    } else {
                                        info!("Автор (ID: {}) также является визирующим, дополнительное уведомление не отправляется", author_tgid);
                                    }
                                }
                            }

                            // Маршрутизация документа по типам
                            match doc.r#type.as_str() {
                                "zakaz" => {
                                    // Проверяем, есть ли принимающий пользователь
                                    let has_prinuser = doc.prinuser.as_ref().map_or(false, |p| !p.is_empty());

                                    if has_prinuser {
                                        let prinuser = doc.prinuser.as_ref().unwrap();
                                        info!("Документ типа 'zakaz' имеет принимающего: {}", prinuser);

                                        // Находим tgid принимающего и отправляем ему документ для приема
                                        if let Ok(Some(prin_tgid)) = models::find_user_tgid_by_name(db_pool, prinuser).await {
                                            let filepath = format!("{}{}", config.misc.doc_folder, doc.filename);

                                            // Создаем клавиатуру для принимающего
                                            let keyboard = InlineKeyboardMarkup::new([
                                                [
                                                    InlineKeyboardButton::callback(
                                                        "✅ Принять",
                                                        format!("document/accept/{}", doc.filename)
                                                    ),
                                                    InlineKeyboardButton::callback(
                                                        "❌ Отклонить",
                                                        format!("document/reject/{}", doc.filename)
                                                    ),
                                                ],
                                            ]);

                                            match bot.send_document(
                                                ChatId(prin_tgid),
                                                InputFile::file(filepath)
                                            )
                                                .caption(format!("Документ для приема: {}\nПодписал: {}", doc.r#type, username))
                                                .reply_markup(keyboard)
                                                .await {
                                                Ok(msg) => {
                                                    models::update_message_id2(db_pool, &doc.filename, msg.id.0 as i64).await?;
                                                    info!("Документ отправлен принимающему {}: {}", prinuser, prin_tgid);
                                                },
                                                Err(e) => warn!("Ошибка при отправке документа принимающему: {}", e),
                                            }
                                        }
                                    } else {
                                        info!("Для документа типа 'zakaz' не указан принимающий: {}", doc.filename);
                                    }},
                                "stroika" => {
                                    // Логика для документов типа строика
                                    if !doc.author.is_empty() {
                                        // Отправка руководителям строительства
                                        for tg_id in [93789360, 879203262].iter() {
                                            let filepath = format!("{}{}", config.misc.doc_folder, doc.filename);
                                            match bot.send_document(
                                                ChatId(*tg_id),
                                                InputFile::file(filepath.clone())
                                            ).await {
                                                Ok(_) => {
                                                    bot.send_message(
                                                        ChatId(*tg_id),
                                                        format!("✅ Поступил новый заказ на Строительство. Автор документа: {}", doc.author)
                                                    ).await?;
                                                    info!("Документ отправлен руководителю строительства: {}", tg_id);
                                                },
                                                Err(e) => warn!("Ошибка при отправке документа руководителю строительства: {}", e),
                                            }
                                        }
                                    } else {
                                        // Если автор не указан
                                        for tg_id in [93789360, 879203262].iter() {
                                            let filepath = format!("{}{}", config.misc.doc_folder, doc.filename);
                                            match bot.send_document(
                                                ChatId(*tg_id),
                                                InputFile::file(filepath.clone())
                                            ).await {
                                                Ok(_) => {
                                                    bot.send_message(
                                                        ChatId(*tg_id),
                                                        "✅ Поступил новый заказ на Строительство."
                                                    ).await?;
                                                    info!("Документ отправлен руководителю строительства: {}", tg_id);
                                                },
                                                Err(e) => warn!("Ошибка при отправке документа руководителю строительства: {}", e),
                                            }
                                        }
                                    }
                                },
                                // Остальные типы документов
                                _ => {
                                    info!("Для документа типа '{}' не требуется специальная обработка", doc.r#type);
                                }
                            }
                        }
                    },
                    "no" => {
                        // ИСПРАВЛЕНИЕ: Детальное логирование для ВСЕХ документов при отклонении
                        info!("=== ДЕТАЛЬНОЕ ЛОГИРОВАНИЕ ОТКЛОНЕНИЯ ===");
                        info!("Документ: {} (тип: {})", doc.filename, doc.r#type);
                        info!("Пользователь: {}", username);
                        info!("Текущий статус: {}", doc.status);

                        // Проверяем текущий статус документа
                        if doc.status == "decline" {
                            info!("Документ уже был отклонен: {}", doc.filename);

                            // Выполняем только ответ на колбэк
                            bot.answer_callback_query(q.id.clone())
                                .text("Документ уже отклонен")
                                .await
                                .context("Ошибка ответа на callback query")?;

                            // Завершаем транзакцию и выходим
                            transaction.commit().await.context("Ошибка завершения транзакции")?;
                            return Ok(());
                        }

                        // Логика обработки отклонения документа
                        sqlx::query("UPDATE sign_docs SET status = 'decline' WHERE filename = ?")
                            .bind(&doc.filename)
                            .execute(&mut *transaction)
                            .await
                            .context("Ошибка обновления статуса документа")?;

                        // Фиксируем транзакцию
                        transaction.commit().await.context("Ошибка завершения транзакции")?;

                        info!("Документ отклонен: {}, пользователь: {}", doc.filename, username);

                        if let Some(message) = q.message.clone() {
                            if let Some(msgid) = doc.msgid {
                                match bot.edit_message_caption(
                                    message.chat.id,
                                    MessageId((msgid as u32).try_into().unwrap_or(0))
                                )
                                    .caption(format!("Документ: {} \nСтатус: ❌ Отклонен \nОтклонил: {}", doc.filename, username))
                                    .parse_mode(teloxide::types::ParseMode::Html)
                                    .reply_markup(InlineKeyboardMarkup::default()) // Убираем кнопки
                                    .await {
                                    Ok(_) => info!("Обновлена подпись сообщения с ID: {}", msgid),
                                    Err(e) => {
                                        warn!("Не удалось обновить подпись сообщения: {}", e);
                                        // Резервная отправка нового сообщения только в случае ошибки
                                        let text = format!("Документ: {} \nСтатус: ❌ Отклонен \nОтклонил: {}", doc.filename, username);
                                        match bot.send_message(message.chat.id, text).await {
                                            Ok(_) => info!("Отправлено резервное сообщение"),
                                            Err(e2) => warn!("Не удалось отправить резервное сообщение: {}", e2),
                                        }
                                    }
                                }
                            }

                            // Уведомляем автора документа
                            if !doc.author.is_empty() {
                                if let Ok(Some(author_tgid)) = models::find_user_tgid_by_name(db_pool, &doc.author).await {
                                    // Проверяем, не является ли автор визирующим по Telegram ID
                                    if user_id != author_tgid {
                                        bot.send_message(
                                            ChatId(author_tgid),
                                            format!("❌ Ваш документ {} отклонен визирующим {}", doc.filename, username)
                                        ).await?;
                                        info!("Отправлено уведомление автору о отклонении документа: {}", author_tgid);
                                    } else {
                                        info!("Автор (ID: {}) также является визирующим, дополнительное уведомление не отправляется", author_tgid);
                                    }
                                }
                            }
                        }
                    },
                    "accept" => {
                        // ИСПРАВЛЕНИЕ: Детальное логирование для ВСЕХ документов при принятии
                        info!("=== ДЕТАЛЬНОЕ ЛОГИРОВАНИЕ ПРИНЯТИЯ ===");
                        info!("Документ: {} (тип: {})", doc.filename, doc.r#type);
                        info!("Пользователь: {}", username);
                        info!("Текущий статус: {}", doc.status);

                        // ПОЛУЧАЕМ АКТУАЛЬНЫЕ ДАННЫЕ ИЗ БД
                        let current_doc = sqlx::query("SELECT status, signuser, prinuser FROM sign_docs WHERE filename = ?")
                            .bind(&doc.filename)
                            .fetch_one(&mut *transaction)
                            .await
                            .context("Ошибка получения актуальных данных документа")?;

                        let current_status = current_doc.get::<String, _>("status");
                        let _current_signuser = current_doc.get::<Option<String>, _>("signuser");
                        let _current_prinuser = current_doc.get::<Option<String>, _>("prinuser");

                        info!("Актуальный статус в БД при принятии: {}", current_status);

                        // Обновляем принимающего пользователя в транзакции
                        sqlx::query("UPDATE sign_docs SET prinuser = ? WHERE filename = ?")
                            .bind(&username)
                            .bind(&doc.filename)
                            .execute(&mut *transaction)
                            .await
                            .context("Ошибка обновления принимающего пользователя")?;

                        // ИСПРАВЛЕНИЕ: Определяем новый статус в зависимости от текущего
                        let new_status = match current_status.as_ref() {
                            "unsigned" => {
                                info!("Принятие документа со статусом unsigned -> upsigned");
                                "upsigned"
                            },
                            "signed" => {
                                info!("Принятие документа со статусом signed -> signedall");
                                "signedall"
                            },
                            "upsigned" => {
                                info!("Документ уже был принят: {}", doc.filename);
                                bot.answer_callback_query(q.id.clone())
                                    .text("Документ уже принят")
                                    .await
                                    .context("Ошибка ответа на callback query")?;
                                transaction.commit().await.context("Ошибка завершения транзакции")?;
                                return Ok(());
                            },
                            "signedall" => {
                                info!("Документ уже полностью подписан: {}", doc.filename);
                                bot.answer_callback_query(q.id.clone())
                                    .text("Документ уже полностью подписан")
                                    .await
                                    .context("Ошибка ответа на callback query")?;
                                transaction.commit().await.context("Ошибка завершения транзакции")?;
                                return Ok(());
                            },
                            _ => {
                                warn!("Неожиданный статус при принятии: {}", current_status);
                                "upsigned" // Fallback
                            }
                        };

                        // Устанавливаем новый статус
                        sqlx::query("UPDATE sign_docs SET status = ? WHERE filename = ?")
                            .bind(new_status)
                            .bind(&doc.filename)
                            .execute(&mut *transaction)
                            .await
                            .context("Ошибка обновления статуса документа")?;

                        info!("Документ принят: {}, принимающий: {}, старый_статус: {}, новый_статус: {}",
          doc.filename, username, current_status, new_status);

                        // Фиксируем транзакцию
                        transaction.commit().await.context("Ошибка завершения транзакции")?;

                        // Обновляем сообщение
                        if let Some(message) = q.message.clone() {
                            if let Some(msgid) = doc.msgid2 {
                                let status_caption = match new_status {
                                    "upsigned" => format!("Документ: {} \nСтатус: ✅ Принят \nПринял: {}", doc.filename, username),
                                    "signedall" => format!("Документ: {} \nСтатус: ✅ Полностью подписан \nПринял: {}", doc.filename, username),
                                    _ => format!("Документ: {} \nСтатус: ✅ Принят \nПринял: {}", doc.filename, username)
                                };

                                match bot.edit_message_caption(
                                    message.chat.id,
                                    MessageId((msgid as u32).try_into().unwrap_or(0))
                                )
                                    .caption(status_caption)
                                    .parse_mode(teloxide::types::ParseMode::Html)
                                    .reply_markup(InlineKeyboardMarkup::default())
                                    .await {
                                    Ok(_) => info!("Обновлена подпись сообщения с ID: {}", msgid),
                                    Err(e) => warn!("Не удалось обновить подпись сообщения: {}", e),
                                }
                            }
                        }

                        // ИСПРАВЛЕНИЕ: Отправляем в группу снабжения при статусе signedall
                        if new_status == "signedall" && matches!(doc.r#type.as_str(), "zayavka" | "zayavka-asu") {
                            let snabgroup = config.misc.snabgroup;
                            let new_topic_id = config.misc.snabgroup_new_topic;
                            let filepath = format!("{}{}", config.misc.doc_folder, doc.filename);

                            // Отправка документа в группу снабжения в тему для новых заявок
                            match send_document_to_topic(
                                &bot,
                                ChatId(snabgroup),
                                new_topic_id,
                                InputFile::file(filepath.clone()),
                                None
                            ).await {
                                Ok(_) => info!("Заявка отправлена в группу снабжения (тема новых) после полного подписания: {}", doc.filename),
                                Err(e) => warn!("Ошибка при отправке заявки в группу снабжения: {}", e),
                            }

                            // Создание клавиатуры с кнопкой "Выполнено"
                            let keyboard = InlineKeyboardMarkup::new([
                                [
                                    InlineKeyboardButton::callback(
                                        "✅ Выполнено",
                                        format!("document/done/{}", doc.filename)
                                    ),
                                ],
                            ]);

                            // Получаем описание для группы снабжения
                            let description_for_snab = get_snab_description(db_pool, &doc).await;

                            // Отправка сообщения с клавиатурой в тему для новых заявок
                            match send_long_message_to_topic(
                                &bot,
                                ChatId(snabgroup),
                                new_topic_id,
                                &description_for_snab,
                                Some(keyboard)
                            ).await {
                                Ok(msg) => {
                                    models::update_message_id2(
                                        db_pool,
                                        &doc.filename,
                                        msg.id.0 as i64
                                    ).await.context("Ошибка обновления ID сообщения")?;
                                    info!("Отправлено сообщение в группу снабжения (тема новых), ID: {}", msg.id.0);
                                },
                                Err(e) => warn!("Ошибка при отправке сообщения в группу снабжения: {}", e),
                            }

                            // Уведомляем автора документа
                            if !doc.author.is_empty() {
                                if let Ok(Some(author_tgid)) = models::find_user_tgid_by_name(db_pool, &doc.author).await {
                                    if user_id != author_tgid {
                                        let notification_text = "✅ Ваша заявка полностью подписана и отправлена в обработку".to_string();

                                        match bot.send_message(ChatId(author_tgid), notification_text).await {
                                            Ok(_) => info!("Отправлено уведомление автору заявки: {}", author_tgid),
                                            Err(e) => warn!("Ошибка при отправке уведомления автору: {}", e),
                                        }
                                    }
                                }
                            }
                        }

                        // Отправляем уведомления другим заинтересованным лицам для документов типа zakaz
                        if doc.r#type == "zakaz" {
                            // Создаем текст сообщения для уведомлений
                            let text_message = match new_status {
                                "upsigned" => format!("Документ: {} \nСтатус: ✅ Принят \nПринял: {}", doc.filename, username),
                                "signedall" => format!("Документ: {} \nСтатус: ✅ Полностью подписан \nПринял: {}", doc.filename, username),
                                _ => format!("Документ: {} \nСтатус: ✅ Принят \nПринял: {}", doc.filename, username)
                            };

                            for (index, tg_id) in [1110342546, 1076814176].iter().enumerate() {
                                if *tg_id > 0 {  // Проверка на валидность ID
                                    // Добавляем небольшую задержку между сообщениями, чтобы избежать гонки
                                    if index > 0 {
                                        tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                                    }

                                    match bot.send_message(
                                        ChatId(*tg_id),
                                        text_message.clone()
                                    )
                                        .parse_mode(teloxide::types::ParseMode::Html)
                                        .await {
                                        Ok(_) => info!("Отправлено уведомление о принятии документа: {}", tg_id),
                                        Err(e) => warn!("Ошибка при отправке уведомления: {}", e),
                                    }
                                }
                            }
                        }
                    },
                    "reject" => {
                        // ИСПРАВЛЕНИЕ: Детальное логирование для ВСЕХ документов при отклонении принимающим
                        info!("=== ДЕТАЛЬНОЕ ЛОГИРОВАНИЕ ОТКЛОНЕНИЯ ПРИНИМАЮЩИМ ===");
                        info!("Документ: {} (тип: {})", doc.filename, doc.r#type);
                        info!("Пользователь: {}", username);
                        info!("Текущий статус: {}", doc.status);

                        // Проверяем текущий статус документа
                        if doc.status == "declined_by_prin" {
                            info!("Документ уже был отклонен принимающим: {}", doc.filename);

                            // Выполняем только ответ на колбэк
                            bot.answer_callback_query(q.id.clone())
                                .text("Документ уже отклонен")
                                .await
                                .context("Ошибка ответа на callback query")?;

                            // Завершаем транзакцию и выходим
                            transaction.commit().await.context("Ошибка завершения транзакции")?;
                            return Ok(());
                        }

                        // Логика отклонения документа принимающим (prinuser)
                        sqlx::query("UPDATE sign_docs SET status = 'declined_by_prin' WHERE filename = ?")
                            .bind(&doc.filename)
                            .execute(&mut *transaction)
                            .await
                            .context("Ошибка обновления статуса документа")?;

                        // Также обновляем принимающего пользователя
                        sqlx::query("UPDATE sign_docs SET prinuser = ? WHERE filename = ?")
                            .bind(&username)
                            .bind(&doc.filename)
                            .execute(&mut *transaction)
                            .await
                            .context("Ошибка обновления принимающего пользователя")?;

                        // Фиксируем транзакцию
                        transaction.commit().await.context("Ошибка завершения транзакции")?;

                        info!("Документ отклонен принимающим: {}, принимающий: {}", doc.filename, username);

                        if let Some(message) = q.message.clone() {
                            if let Some(msgid) = doc.msgid2 {
                                match bot.edit_message_caption(
                                    message.chat.id,
                                    MessageId((msgid as u32).try_into().unwrap_or(0))
                                )
                                    .caption(format!("Документ: {} \nСтатус: ❌ Отклонен принимающим \nОтклонил: {}", doc.filename, username))
                                    .parse_mode(teloxide::types::ParseMode::Html)
                                    .reply_markup(InlineKeyboardMarkup::default()) // Убираем кнопки
                                    .await {
                                    Ok(_) => info!("Обновлена подпись сообщения с ID: {}", msgid),
                                    Err(e) => {
                                        warn!("Не удалось обновить подпись сообщения: {}", e);
                                        // Резервная отправка нового сообщения только в случае ошибки
                                        let text = format!("Документ: {} \nСтатус: ❌ Отклонен принимающим \nОтклонил: {}", doc.filename, username);
                                        match bot.send_message(message.chat.id, text).await {
                                            Ok(_) => info!("Отправлено резервное сообщение"),
                                            Err(e2) => warn!("Не удалось отправить резервное сообщение: {}", e2),
                                        }
                                    }
                                }
                            }

                            // Уведомляем автора и визирующего с задержкой между сообщениями
                            if !doc.author.is_empty() {
                                if let Ok(Some(author_tgid)) = models::find_user_tgid_by_name(db_pool, &doc.author).await {
                                    // Проверяем, не является ли автор принимающим по Telegram ID
                                    if user_id != author_tgid {
                                        let message_text = format!("❌ Ваш документ {} отклонен принимающим {}", doc.filename, username);

                                        bot.send_message(
                                            ChatId(author_tgid),
                                            message_text
                                        ).await?;
                                        info!("Отправлено уведомление автору об отклонении документа: {}", author_tgid);

                                        // Добавляем задержку перед следующим сообщением
                                        tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                                    } else {
                                        info!("Автор (ID: {}) также является принимающим, дополнительное уведомление не отправляется", author_tgid);
                                    }
                                }
                            }

                            // Уведомляем визирующего только если документ был ранее подписан
                            if doc.status == "signed" {
                                if let Some(signuser) = &doc.signuser {
                                    if !signuser.is_empty() {
                                        if let Ok(Some(sign_tgid)) = models::find_user_tgid_by_name(db_pool, signuser).await {
                                            // Проверяем, не является ли визирующий принимающим или автором
                                            if user_id != sign_tgid {
                                                bot.send_message(
                                                    ChatId(sign_tgid),
                                                    format!("❌ Документ {}, который вы подписали, отклонен принимающим {}", doc.filename, username)
                                                ).await?;
                                                info!("Отправлено уведомление визирующему об отклонении документа: {}", sign_tgid);
                                            } else {
                                                info!("Визирующий (ID: {}) также является принимающим, дополнительное уведомление не отправляется", sign_tgid);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    },
                    "done" => {
                        // ИСПРАВЛЕНИЕ: Детальное логирование для ВСЕХ документов при выполнении
                        info!("=== ДЕТАЛЬНОЕ ЛОГИРОВАНИЕ ВЫПОЛНЕНИЯ ===");
                        info!("Документ: {} (тип: {})", doc.filename, doc.r#type);
                        info!("Пользователь: {}", username);
                        info!("Текущий статус: {}", doc.status);

                        // Документ выполнен (для группы снабжения)
                        let snabgroup = config.misc.snabgroup;
                        let done_topic_id = config.misc.snabgroup_done_topic;

                        // Проверка на обработку того же самого сообщения
                        if let Some(msgid2) = doc.msgid2 {
                            // Начинаем транзакцию для обновления статуса
                            let mut tx = pool.begin().await.context("Ошибка начала транзакции")?;

                            // Проверяем текущий статус документа в БД для исключения дублирования
                            let current_status = sqlx::query("SELECT status FROM sign_docs WHERE filename = ? FOR UPDATE")
                                .bind(&doc.filename)
                                .fetch_optional(&mut *tx)
                                .await
                                .context("Ошибка при получении текущего статуса")?
                                .map(|row: sqlx::mysql::MySqlRow| row.get::<String, _>("status"));

                            if let Some(status) = current_status {
                                if status == "done" {
                                    info!("Документ уже был отмечен как выполненный: {}", doc.filename);

                                    // Завершаем транзакцию и отвечаем на колбэк
                                    tx.commit().await.context("Ошибка завершения транзакции")?;
                                    bot.answer_callback_query(q.id.clone())
                                        .text("Документ уже отмечен как выполненный")
                                        .await
                                        .context("Ошибка ответа на callback query")?;
                                    return Ok(());
                                }

                                // Обновляем статус в транзакции
                                sqlx::query("UPDATE sign_docs SET status = 'done' WHERE filename = ?")
                                    .bind(&doc.filename)
                                    .execute(&mut *tx)
                                    .await
                                    .context("Ошибка обновления статуса")?;

                                // Фиксируем транзакцию
                                tx.commit().await.context("Ошибка завершения транзакции")?;

                                info!("Документ помечен как выполненный: {}, пользователь: {}", doc.filename, username);
                            } else {
                                // Документ не найден, отменяем транзакцию
                                tx.rollback().await.context("Ошибка отмены транзакции")?;
                                warn!("Документ не найден при обновлении статуса: {}", doc.filename);
                                bot.answer_callback_query(q.id.clone())
                                    .text("Документ не найден")
                                    .await
                                    .context("Ошибка ответа на callback query")?;
                                return Ok(());
                            }

                            // Получаем расширенное описание с содержанием для финального сообщения
                            let final_description = get_snab_description(db_pool, &doc).await;

                            // Формируем финальный текст с информацией о выполнении
                            let completed_text = format!(
                                "{}\nВыполнено: {} ✅\n\n📋 Заявка обработана и выполнена",
                                final_description,
                                username
                            );

                            // СНАЧАЛА отправляем в тему выполненных заявок с документом
                            let filepath = format!("{}{}", config.misc.doc_folder, doc.filename);

                            // Отправляем документ в тему выполненных
                            match send_document_to_topic(
                                &bot,
                                ChatId(snabgroup),
                                done_topic_id,
                                InputFile::file(filepath.clone()),
                                Some(format!("✅ ВЫПОЛНЕНО\n\nДокумент: {}", doc.filename))
                            ).await {
                                Ok(_) => info!("Документ отправлен в тему выполненных заявок: {}", doc.filename),
                                Err(e) => warn!("Ошибка при отправке документа в тему выполненных: {}", e),
                            }

                            // Затем отправляем детальное описание в тему выполненных заявок
                            match send_long_message_to_topic(
                                &bot,
                                ChatId(snabgroup),
                                done_topic_id,
                                &completed_text,
                                None // Без кнопок
                            ).await {
                                Ok(completed_msg) => {
                                    info!("Отправлено сообщение о выполнении в тему выполненных заявок, ID: {}", completed_msg.id.0);

                                    // Обновляем msgid3 для отслеживания сообщения в теме выполненных
                                    if let Err(e) = models::update_message_id3(db_pool, &doc.filename, completed_msg.id.0 as i64).await {
                                        warn!("Ошибка обновления ID сообщения в выполненных: {}", e);
                                    }
                                },
                                Err(e) => warn!("Ошибка при отправке сообщения в тему выполненных: {}", e),
                            }

                            // ТЕПЕРЬ удаляем ВСЕ связанные сообщения из темы новых заявок
                            // Удаляем сообщение с кнопкой (msgid2)
                            match bot.delete_message(
                                ChatId(snabgroup),
                                MessageId((msgid2 as u32).try_into().unwrap_or(0))
                            ).await {
                                Ok(_) => info!("Удалено сообщение с кнопкой из темы новых заявок, ID: {}", msgid2),
                                Err(e) => warn!("Ошибка при удалении сообщения с кнопкой из темы новых: {}", e),
                            }

                            // КРИТИЧЕСКИ ВАЖНО: Нужно также найти и удалить сообщение с документом
                            // Поскольку мы не сохраняем ID сообщения с документом отдельно,
                            // попробуем удалить сообщение с ID msgid2-1 (обычно документ отправляется первым)
                            let document_msg_id = msgid2 - 1;
                            match bot.delete_message(
                                ChatId(snabgroup),
                                MessageId((document_msg_id as u32).try_into().unwrap_or(0))
                            ).await {
                                Ok(_) => info!("Удалено сообщение с документом из темы новых заявок, ID: {}", document_msg_id),
                                Err(e) => {
                                    warn!("Не удалось удалить сообщение с документом ID {}: {}", document_msg_id, e);

                                    // Попробуем другие возможные ID
                                    for offset in [-2i64, -3i64, 1i64, 2i64] {
                                        let try_msg_id = msgid2 + offset;
                                        match bot.delete_message(
                                            ChatId(snabgroup),
                                            MessageId((try_msg_id as u32).try_into().unwrap_or(0))
                                        ).await {
                                            Ok(_) => {
                                                info!("Удалено сообщение с документом из темы новых заявок, ID: {}", try_msg_id);
                                                break;
                                            },
                                            Err(_) => continue,
                                        }
                                    }
                                },
                            }

                            // Уведомляем автора документа с задержкой
                            if !doc.author.is_empty() {
                                if let Ok(Some(author_tgid)) = models::find_user_tgid_by_name(db_pool, &doc.author).await {
                                    // Небольшая задержка перед отправкой уведомления автору
                                    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;

                                    // Получаем информацию о подписантах для уведомления автору
                                    let author_approval_info = match sqlx::query("SELECT signuser, prinuser FROM sign_docs WHERE filename = ?")
                                        .bind(&doc.filename)
                                        .fetch_optional(db_pool)
                                        .await {
                                        Ok(Some(row)) => {
                                            let signuser = row.get::<Option<String>, _>("signuser").unwrap_or_default();
                                            let prinuser = row.get::<Option<String>, _>("prinuser").unwrap_or_default();

                                            let mut info = String::new();
                                            if !signuser.is_empty() {
                                                info.push_str(&format!("Виз.лицо ✅ {}\n", signuser));
                                            }
                                            if !prinuser.is_empty() {
                                                info.push_str(&format!("Зав.склад ✅ {}\n", prinuser));
                                            }
                                            info
                                        },
                                        _ => String::new()
                                    };

                                    // Отправляем автору и документ, и уведомление
                                    match bot.send_document(
                                        ChatId(author_tgid),
                                        InputFile::file(filepath.clone())
                                    )
                                        .caption(format!(
                                            "✅ Ваша заявка выполнена!\n\nАвтор документа: {}\n{}Выполнено: {}\n\nДокумент: {}",
                                            doc.author,
                                            author_approval_info,
                                            username,
                                            doc.filename
                                        ))
                                        .await {
                                        Ok(_) => info!("Отправлено уведомление с документом автору о выполнении заявки: {}", author_tgid),
                                        Err(e) => warn!("Ошибка при отправке уведомления автору: {}", e),
                                    }
                                }
                            }
                        }
                    },
                    _ => {
                        warn!("Неизвестное действие с документом: {}", action);
                        if let Some(message) = q.message.clone() {
                            bot.send_message(
                                message.chat.id,
                                format!("Неизвестное действие с документом: {}", action)
                            ).await?;
                        }
                    }
                }
            } else {
                error!("Документ не найден: {}", filename);
                if let Some(message) = q.message.clone() {
                    bot.send_message(
                        message.chat.id,
                        format!("Документ {} не найден", filename)
                    ).await?;
                }
            }

            // Отвечаем на колбэк, чтобы убрать индикатор загрузки
            bot.answer_callback_query(q.id.clone())
                .await
                .context("Ошибка ответа на callback query")?;
        }
    }

    Ok(())
}