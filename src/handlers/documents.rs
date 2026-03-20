use teloxide::{prelude::*, types::{InlineKeyboardMarkup, InlineKeyboardButton, InputFile}};
use sqlx::{mysql::MySqlPool, Row}; // Добавляем трейт Row
use anyhow::Result;
use std::sync::Arc;
use log::info;
use chrono::Utc;
use std::path::Path;

use crate::config;

// Структура для представления документа
pub struct Document {
    pub id: i64,
    pub doc_type: String,
    pub num: Option<String>,
    pub author: String,
    pub status: String,
    pub signuser: Option<String>,
    pub filename: String,
    pub prinuser: Option<String>,
}

// Функция для отображения документов определенного типа
pub async fn show_documents_of_type(
    bot: Bot,
    chat_id: ChatId,
    user_id: i64,
    doc_type: &str,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    info!("Отображение документов типа {} для пользователя {}", doc_type, user_id);

    // Запрос к базе данных для получения документов указанного типа
    let documents = sqlx::query("SELECT num, status FROM sign_docs WHERE type = ? ORDER BY num DESC LIMIT 1000")
        .bind(doc_type)
        .map(|row: sqlx::mysql::MySqlRow| {
            (
                row.get::<Option<String>, _>("num"),
                row.get::<String, _>("status")
            )
        })
        .fetch_all(&*pool)
        .await?;

    if documents.is_empty() {
        bot.send_message(chat_id, format!("Документы типа {} не найдены", doc_type)).await?;
        return Ok(());
    }

    // Создаем клавиатуру с номерами документов
    let mut keyboard_rows = Vec::new();

    for (num, status) in documents {
        let num_str = num.unwrap_or_else(|| "Без номера".to_string());
        let status_icon = if status == "signed" { "✅" } else { "❌" };

        keyboard_rows.push(vec![InlineKeyboardButton::callback(
            format!("{} - {}", num_str, status_icon),
            format!("doc_select_{}_num_{}", doc_type, num_str)
        )]);
    }

    // Добавляем кнопки навигации внизу
    keyboard_rows.push(vec![
        InlineKeyboardButton::callback("⬅️ Назад", "doc_back_to_types"),
        InlineKeyboardButton::callback("🐷 Закрыть окно", "menu_close"),
    ]);

    let keyboard = InlineKeyboardMarkup::new(keyboard_rows);

    // Отправляем сообщение со списком документов
    bot.send_message(chat_id, format!("Выберите документ типа {}", doc_type))
        .reply_markup(keyboard)
        .await?;

    Ok(())
}

// Функция для отображения деталей конкретного документа
pub async fn show_document_details(
    bot: Bot,
    chat_id: ChatId,
    user_id: i64,
    doc_type: &str,
    doc_num: &str,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    info!("Отображение деталей документа типа {} номер {} для пользователя {}", doc_type, doc_num, user_id);

    // Запрос к базе данных для получения деталей документа
    let document = sqlx::query("SELECT filename, author, status, signuser, prinuser FROM sign_docs WHERE type = ? AND num = ? LIMIT 1")
        .bind(doc_type)
        .bind(doc_num)
        .map(|row: sqlx::mysql::MySqlRow| {
            (
                row.get::<String, _>("filename"),
                row.get::<String, _>("author"),
                row.get::<String, _>("status"),
                row.get::<Option<String>, _>("signuser"),
                row.get::<Option<String>, _>("prinuser")
            )
        })
        .fetch_optional(&*pool)
        .await?;

    if let Some((filename, author, status, signuser, prinuser)) = document {
        // Создаем сообщение с деталями документа
        let details = format!(
            "<u>Информация по документу</u>:\n\n\
            <b>Имя</b>: {}\n\
            <b>Автор</b>: {}\n\
            <b>Статус</b>: {}\n\
            <b>Визирующий</b>: {}\n\
            <b>Принимающий</b>: {}\n",
            filename,
            author,
            status,
            signuser.unwrap_or_else(|| "Не указан".to_string()),
            prinuser.unwrap_or_else(|| "Не указан".to_string())
        );

        // Создаем клавиатуру для действий с документом
        let mut keyboard_rows = Vec::new();
        keyboard_rows.push(vec![InlineKeyboardButton::callback("Изменить статус", format!("doc_status_change_{}", filename))]);
        keyboard_rows.push(vec![InlineKeyboardButton::callback("Повторно отправить", format!("doc_resend_{}", filename))]);
        keyboard_rows.push(vec![InlineKeyboardButton::callback("Получить pdf", format!("doc_get_pdf_{}", filename))]);
        keyboard_rows.push(vec![
            InlineKeyboardButton::callback("⬅️ Назад", format!("doc_back_to_list_{}", doc_type)),
            InlineKeyboardButton::callback("🐷 Закрыть окно", "menu_close"),
        ]);

        let keyboard = InlineKeyboardMarkup::new(keyboard_rows);

        // Отправляем сообщение с деталями документа
        bot.send_message(chat_id, details)
            .parse_mode(teloxide::types::ParseMode::Html)
            .reply_markup(keyboard)
            .await?;
    } else {
        bot.send_message(chat_id, "Документ не найден").await?;
    }

    Ok(())
}

// Функция для изменения статуса документа
pub async fn show_status_change_options(
    bot: Bot,
    chat_id: ChatId,
    user_id: i64,
    filename: &str,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    info!("Отображение опций изменения статуса для документа {} пользователем {}", filename, user_id);

    // Запрос к базе данных для получения текущего статуса документа
    let document = sqlx::query("SELECT status FROM sign_docs WHERE filename = ? LIMIT 1")
        .bind(filename)
        .map(|row: sqlx::mysql::MySqlRow| {
            row.get::<String, _>("status")
        })
        .fetch_optional(&*pool)
        .await?;

    if let Some(status) = document {
        // Создаем сообщение с опциями изменения статуса
        let message = format!(
            "<u>Выберите новый статус документа {}</u>:\n\n\
            <b>Текущий статус</b>: {}\n",
            filename,
            status
        );

        // Создаем клавиатуру для опций изменения статуса
        let mut keyboard_rows = Vec::new();
        keyboard_rows.push(vec![InlineKeyboardButton::callback("Подписан ✅", format!("doc_status_signed_{}", filename))]);
        keyboard_rows.push(vec![InlineKeyboardButton::callback("Отклонен ❌", format!("doc_status_declined_{}", filename))]);
        keyboard_rows.push(vec![
            InlineKeyboardButton::callback("⬅️ Назад", format!("doc_back_to_details_{}", filename)),
            InlineKeyboardButton::callback("🐷 Закрыть окно", "menu_close"),
        ]);

        let keyboard = InlineKeyboardMarkup::new(keyboard_rows);

        // Отправляем сообщение с опциями изменения статуса
        bot.send_message(chat_id, message)
            .parse_mode(teloxide::types::ParseMode::Html)
            .reply_markup(keyboard)
            .await?;
    } else {
        bot.send_message(chat_id, "Документ не найден").await?;
    }

    Ok(())
}

// Функция для обновления статуса документа на "подписан"
pub async fn update_document_status_signed(
    bot: Bot,
    chat_id: ChatId,
    user_id: i64,
    filename: &str,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    info!("Обновление статуса документа {} на 'подписан' пользователем {}", filename, user_id);

    // Получаем текущую метку времени
    let current_time = Utc::now().timestamp() as i64;

    // Обновляем статус документа в базе данных
    sqlx::query("UPDATE sign_docs SET status = 'signed', signdate = ? WHERE filename = ?")
        .bind(current_time)
        .bind(filename)
        .execute(&*pool)
        .await?;

    // Уведомляем пользователя
    bot.send_message(chat_id, format!("Статус документа {} обновлен на 'Подписан'", filename)).await?;

    Ok(())
}

// Функция для обновления статуса документа на "отклонен"
pub async fn update_document_status_declined(
    bot: Bot,
    chat_id: ChatId,
    user_id: i64,
    filename: &str,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    info!("Обновление статуса документа {} на 'отклонен' пользователем {}", filename, user_id);

    // Получаем текущую метку времени
    let current_time = Utc::now().timestamp() as i64;

    // Обновляем статус документа в базе данных
    sqlx::query("UPDATE sign_docs SET status = 'decline', signdate = ? WHERE filename = ?")
        .bind(current_time)
        .bind(filename)
        .execute(&*pool)
        .await?;

    // Уведомляем пользователя
    bot.send_message(chat_id, format!("Статус документа {} обновлен на 'Отклонен'", filename)).await?;

    Ok(())
}

// Функция для отправки PDF-документа
pub async fn send_document_pdf(
    bot: Bot,
    chat_id: ChatId,
    user_id: i64,
    filename: &str,
    config: Arc<config::Config>,
) -> Result<()> {
    info!("Отправка PDF-документа {} пользователю {}", filename, user_id);

    // Составляем полный путь к документу
    let doc_path = format!("{}{}", config.misc.doc_folder, filename);

    // Проверяем, существует ли файл
    if Path::new(&doc_path).exists() {
        // Отправляем файл
        bot.send_document(chat_id, InputFile::file(doc_path)).await?;
    } else {
        bot.send_message(chat_id, format!("Файл {} не найден", filename)).await?;
    }

    Ok(())
}

// Функция для обработки выбора типа документа
pub async fn handle_document_type_selection(
    bot: Bot,
    q: CallbackQuery,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    if let Some(data) = &q.data {
        if let Some(doc_type) = data.strip_prefix("doc_type_") {
            let user_id = q.from.id.0 as i64;

            // Отвечаем на колбэк, чтобы убрать индикатор загрузки
            bot.answer_callback_query(q.id.clone()).await?;

            // Удаляем исходное сообщение
            if let Some(message) = q.message.clone() {
                bot.delete_message(message.chat.id, message.id).await?;

                // Показываем документы выбранного типа
                show_documents_of_type(bot, message.chat.id, user_id, doc_type, pool).await?;
            }
        }
    }

    Ok(())
}

// Функция для обработки выбора документа
pub async fn handle_document_selection(
    bot: Bot,
    q: CallbackQuery,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    if let Some(data) = &q.data {
        if let Some(rest) = data.strip_prefix("doc_select_") {
            if let Some((doc_type, doc_num)) = rest.split_once("_num_") {
                let user_id = q.from.id.0 as i64;

                // Отвечаем на колбэк, чтобы убрать индикатор загрузки
                bot.answer_callback_query(q.id.clone()).await?;

                // Удаляем исходное сообщение
                if let Some(message) = q.message.clone() {
                    bot.delete_message(message.chat.id, message.id).await?;

                    // Показываем детали выбранного документа
                    show_document_details(bot, message.chat.id, user_id, doc_type, doc_num, pool).await?;
                }
            }
        }
    }

    Ok(())
}

// Функция для обработки возврата к типам документов
pub async fn handle_back_to_document_types(
    bot: Bot,
    q: CallbackQuery,
) -> Result<()> {
    // Отвечаем на колбэк, чтобы убрать индикатор загрузки
    bot.answer_callback_query(q.id.clone()).await?;

    // Удаляем исходное сообщение
    if let Some(message) = q.message.clone() {
        bot.delete_message(message.chat.id, message.id).await?;

        // Создаем клавиатуру с типами документов
        let keyboard = InlineKeyboardMarkup::new([
            [
                InlineKeyboardButton::callback("Заказ", "doc_type_zakaz"),
                InlineKeyboardButton::callback("Заказ стройка", "doc_type_stroika"),
            ],
            [
                InlineKeyboardButton::callback("Акт списания", "doc_type_spisanie"),
                InlineKeyboardButton::callback("ТТН", "doc_type_ttn"),
            ],
            [
                InlineKeyboardButton::callback("Заявка дополнительно", "doc_type_zayavka-dop"),
                InlineKeyboardButton::callback("Заявка", "doc_type_zayavka"),
            ],
            [
                InlineKeyboardButton::callback("Заявка АСУ", "doc_type_zayavka-asu"),
                InlineKeyboardButton::callback("Материалы для АСУ", "doc_type_spec-asu"),
            ],
            [
                InlineKeyboardButton::callback("Заказ в раскрой", "doc_type_raskroy"),
                InlineKeyboardButton::callback("Авансовый отчет", "doc_type_avans"),
            ],
            [
                InlineKeyboardButton::callback("Перемещение", "doc_type_perem"),
                InlineKeyboardButton::callback("Полимерная доработка", "doc_type_polimer"),
            ],
            [
                InlineKeyboardButton::callback("⬅️ Назад", "menu_back"),
                InlineKeyboardButton::callback("🐷 Закрыть окно", "menu_close"),
            ],
        ]);

        // Отправляем сообщение с типами документов
        bot.send_message(message.chat.id, "Выберите вид документа")
            .reply_markup(keyboard)
            .await?;
    }

    Ok(())
}

// Функция для обработки возврата к списку документов
pub async fn handle_back_to_document_list(
    bot: Bot,
    q: CallbackQuery,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    if let Some(data) = &q.data {
        if let Some(doc_type) = data.strip_prefix("doc_back_to_list_") {
            let user_id = q.from.id.0 as i64;

            // Отвечаем на колбэк, чтобы убрать индикатор загрузки
            bot.answer_callback_query(q.id.clone()).await?;

            // Удаляем исходное сообщение
            if let Some(message) = q.message.clone() {
                bot.delete_message(message.chat.id, message.id).await?;

                // Показываем документы выбранного типа
                show_documents_of_type(bot, message.chat.id, user_id, doc_type, pool).await?;
            }
        }
    }

    Ok(())
}

// Функция для обработки возврата к деталям документа
pub async fn handle_back_to_document_details(
    bot: Bot,
    q: CallbackQuery,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    if let Some(data) = &q.data {
        if let Some(filename) = data.strip_prefix("doc_back_to_details_") {
            let user_id = q.from.id.0 as i64;

            // Отвечаем на колбэк, чтобы убрать индикатор загрузки
            bot.answer_callback_query(q.id.clone()).await?;

            // Получаем информацию о документе из базы данных
            let document = sqlx::query("SELECT type, num FROM sign_docs WHERE filename = ? LIMIT 1")
                .bind(filename)
                .map(|row: sqlx::mysql::MySqlRow| {
                    (
                        row.get::<String, _>("type"),
                        row.get::<Option<String>, _>("num")
                    )
                })
                .fetch_optional(&*pool)
                .await?;

            if let Some((doc_type, doc_num)) = document {
                // Удаляем исходное сообщение
                if let Some(message) = q.message.clone() {
                    bot.delete_message(message.chat.id, message.id).await?;

                    // Показываем детали документа
                    show_document_details(
                        bot,
                        message.chat.id,
                        user_id,
                        &doc_type,
                        &doc_num.unwrap_or_else(|| "Без номера".to_string()),
                        pool
                    ).await?;
                }
            } else {
                if let Some(message) = q.message.clone() {
                    bot.send_message(message.chat.id, "Документ не найден").await?;
                }
            }
        }
    }

    Ok(())
}

// Функция для обработки изменения статуса документа
pub async fn handle_status_change(
    bot: Bot,
    q: CallbackQuery,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    if let Some(data) = &q.data {
        if let Some(filename) = data.strip_prefix("doc_status_change_") {
            let user_id = q.from.id.0 as i64;

            // Отвечаем на колбэк, чтобы убрать индикатор загрузки
            bot.answer_callback_query(q.id.clone()).await?;

            // Удаляем исходное сообщение
            if let Some(message) = q.message.clone() {
                bot.delete_message(message.chat.id, message.id).await?;

                // Показываем опции изменения статуса
                show_status_change_options(bot, message.chat.id, user_id, filename, pool).await?;
            }
        }
    }

    Ok(())
}

// Функция для обработки повторной отправки документа
pub async fn handle_resend_document(
    bot: Bot,
    q: CallbackQuery,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    if let Some(data) = &q.data {
        if let Some(filename) = data.strip_prefix("doc_resend_") {
            let _user_id = q.from.id.0 as i64; // Префикс с подчёркиванием для указания намеренного неиспользования

            // Отвечаем на колбэк, чтобы убрать индикатор загрузки
            bot.answer_callback_query(q.id.clone()).await?;

            // Получаем информацию о документе для повторной отправки
            let document = sqlx::query("SELECT type, num, author, signuser FROM sign_docs WHERE filename = ? LIMIT 1")
                .bind(filename)
                .map(|row: sqlx::mysql::MySqlRow| {
                    (
                        row.get::<String, _>("type"),
                        row.get::<Option<String>, _>("num"),
                        row.get::<String, _>("author"),
                        row.get::<Option<String>, _>("signuser")
                    )
                })
                .fetch_optional(&*pool)
                .await?;

            if let Some((_doc_type, _doc_num, _author, _signuser)) = document {
                if let Some(message) = q.message.clone() {
                    // Уведомляем пользователя о повторной отправке
                    bot.send_message(
                        message.chat.id,
                        format!("Документ {} будет повторно отправлен", filename)
                    ).await?;

                    // Здесь будет код для повторной отправки документа
                    // В будущих версиях можно реализовать отправку уведомлений заинтересованным сторонам
                }
            } else {
                if let Some(message) = q.message.clone() {
                    bot.send_message(message.chat.id, "Документ не найден").await?;
                }
            }
        }
    }

    Ok(())
}

// Функция для обработки запроса PDF-документа
pub async fn handle_get_pdf(
    bot: Bot,
    q: CallbackQuery,
    config: Arc<config::Config>,
) -> Result<()> {
    if let Some(data) = &q.data {
        if let Some(filename) = data.strip_prefix("doc_get_pdf_") {
            let user_id = q.from.id.0 as i64;

            // Отвечаем на колбэк, чтобы убрать индикатор загрузки
            bot.answer_callback_query(q.id.clone()).await?;

            // Отправляем PDF-документ
            if let Some(message) = q.message.clone() {
                send_document_pdf(bot, message.chat.id, user_id, filename, config).await?;
            }
        }
    }

    Ok(())
}

// Функция для обработки обновления статуса документа на "подписан"
pub async fn handle_status_signed(
    bot: Bot,
    q: CallbackQuery,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    if let Some(data) = &q.data {
        if let Some(filename) = data.strip_prefix("doc_status_signed_") {
            let user_id = q.from.id.0 as i64;

            // Отвечаем на колбэк, чтобы убрать индикатор загрузки
            bot.answer_callback_query(q.id.clone()).await?;

            // Удаляем исходное сообщение
            if let Some(message) = q.message.clone() {
                bot.delete_message(message.chat.id, message.id).await?;

                // Обновляем статус документа на "подписан"
                update_document_status_signed(bot, message.chat.id, user_id, filename, pool).await?;
            }
        }
    }

    Ok(())
}

// Функция для обработки обновления статуса документа на "отклонен"
pub async fn handle_status_declined(
    bot: Bot,
    q: CallbackQuery,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    if let Some(data) = &q.data {
        if let Some(filename) = data.strip_prefix("doc_status_declined_") {
            let user_id = q.from.id.0 as i64;

            // Отвечаем на колбэк, чтобы убрать индикатор загрузки
            bot.answer_callback_query(q.id.clone()).await?;

            // Удаляем исходное сообщение
            if let Some(message) = q.message.clone() {
                bot.delete_message(message.chat.id, message.id).await?;

                // Обновляем статус документа на "отклонен"
                update_document_status_declined(bot, message.chat.id, user_id, filename, pool).await?;
            }
        }
    }

    Ok(())
}