use teloxide::{prelude::*, types::{InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery}};
use anyhow::Result;
use std::sync::Arc;
use log::info;

use crate::config;

// Функция для отображения основного меню
pub async fn show_main_menu(
    bot: Bot,
    msg: Message,
    _config: Arc<config::Config>, // Добавляем подчёркивание
) -> Result<()> {
    let user_id = msg.from().unwrap().id.0 as i64;

    info!("Отображение главного меню для пользователя {}", user_id);

    // Создаём клавиатуру с опциями меню - используем векторы вместо массивов для гибкости
    let mut keyboard_rows = Vec::new();

    // Добавляем строки с парами кнопок
    keyboard_rows.push(vec![
        InlineKeyboardButton::callback("🕵️ Документы", "menu_documents"),
        InlineKeyboardButton::callback("👷‍ Пользователи", "menu_users"),
    ]);

    keyboard_rows.push(vec![
        InlineKeyboardButton::callback("🌠 Генератор изображений", "menu_gen_image"),
        InlineKeyboardButton::callback("🤖 Генератор текста", "menu_gen_text"),
    ]);

    keyboard_rows.push(vec![
        InlineKeyboardButton::callback("👾 Поддержка", "menu_help"),
        InlineKeyboardButton::callback("🎫 История", "menu_history"),
    ]);

    // Добавляем кнопку закрытия в свою строку
    keyboard_rows.push(vec![
        InlineKeyboardButton::callback("🐷 Закрыть окно", "menu_close"),
    ]);

    let keyboard = InlineKeyboardMarkup::new(keyboard_rows);

    // Отправляем сообщение с меню
    bot.send_message(
        msg.chat.id,
        "Привет. Я бот ztta использующий нейросети от OpenAI. Сейчас вы находитесь в личном кабинете",
    )
        .reply_markup(keyboard)
        .await?;

    Ok(())
}

// Обработчик колбэков меню
pub async fn handle_menu_callback(
    bot: Bot,
    q: CallbackQuery,
    config: Arc<config::Config>,
) -> Result<()> {
    // Получаем данные колбэка
    if let Some(data) = &q.data {
        let user_id = q.from.id.0 as i64;

        match data.as_str() {
            "menu_documents" => {
                info!("Пользователь {} выбрал меню документов", user_id);

                // Отвечаем на колбэк
                bot.answer_callback_query(q.id.clone()).await?;

                // Показываем меню типов документов
                if let Some(message) = q.message.clone() {
                    bot.delete_message(message.chat.id, message.id).await?;

                    // Создаём клавиатуру с типами документов - используем векторы
                    let mut keyboard_rows = Vec::new();

                    // Добавляем кнопки типов документов парами
                    keyboard_rows.push(vec![
                        InlineKeyboardButton::callback("Заказ", "doc_type_zakaz"),
                        InlineKeyboardButton::callback("Заказ стройка", "doc_type_stroika"),
                    ]);

                    keyboard_rows.push(vec![
                        InlineKeyboardButton::callback("Акт списания", "doc_type_spisanie"),
                        InlineKeyboardButton::callback("ТТН", "doc_type_ttn"),
                    ]);

                    keyboard_rows.push(vec![
                        InlineKeyboardButton::callback("Заявка дополнительно", "doc_type_zayavka-dop"),
                        InlineKeyboardButton::callback("Заявка", "doc_type_zayavka"),
                    ]);

                    keyboard_rows.push(vec![
                        InlineKeyboardButton::callback("Заявка АСУ", "doc_type_zayavka-asu"),
                        InlineKeyboardButton::callback("Материалы для АСУ", "doc_type_spec-asu"),
                    ]);

                    keyboard_rows.push(vec![
                        InlineKeyboardButton::callback("Заказ в раскрой", "doc_type_raskroy"),
                        InlineKeyboardButton::callback("Авансовый отчет", "doc_type_avans"),
                    ]);

                    keyboard_rows.push(vec![
                        InlineKeyboardButton::callback("Перемещение", "doc_type_perem"),
                        InlineKeyboardButton::callback("Полимерная доработка", "doc_type_polimer"),
                    ]);

                    keyboard_rows.push(vec![
                        InlineKeyboardButton::callback("⬅️ Назад", "menu_back"),
                        InlineKeyboardButton::callback("🐷 Закрыть окно", "menu_close"),
                    ]);

                    let keyboard = InlineKeyboardMarkup::new(keyboard_rows);

                    // Отправляем сообщение с типами документов
                    bot.send_message(message.chat.id, "Выберите вид документа")
                        .reply_markup(keyboard)
                        .await?;
                }
            }
            "menu_users" => {
                info!("Пользователь {} выбрал меню пользователей", user_id);

                // Проверяем, является ли пользователь администратором
                if config.tg_bot.admin_ids.contains(&user_id) {
                    // Отвечаем на колбэк
                    bot.answer_callback_query(q.id.clone()).await?;

                    // Показываем меню пользователей для администраторов
                    if let Some(message) = q.message.clone() {
                        bot.delete_message(message.chat.id, message.id).await?;

                        // Создаем клавиатуру для управления пользователями - используем векторы
                        let mut keyboard_rows = Vec::new();

                        keyboard_rows.push(vec![
                            InlineKeyboardButton::callback("Добавить пользователя", "users_add"),
                            InlineKeyboardButton::callback("Изменить пользователя", "users_edit"),
                        ]);

                        keyboard_rows.push(vec![
                            InlineKeyboardButton::callback("⬅️ Назад", "menu_back"),
                            InlineKeyboardButton::callback("🐷 Закрыть окно", "menu_close"),
                        ]);

                        let keyboard = InlineKeyboardMarkup::new(keyboard_rows);

                        // Отправляем сообщение с меню пользователей
                        bot.send_message(message.chat.id, "Что вы хотите сделать?")
                            .reply_markup(keyboard)
                            .await?;
                    }
                } else {
                    // Отвечаем на колбэк с предупреждением
                    bot.answer_callback_query(q.id.clone())
                        .text("У вас нет доступа к этому разделу")
                        .show_alert(true)
                        .await?;
                }
            }
            "menu_gen_image" | "menu_gen_text" | "menu_help" | "menu_history" => {
                // Временная заглушка для нереализованных функций
                bot.answer_callback_query(q.id.clone())
                    .text("Эта функция находится в разработке")
                    .await?;
            },
            "menu_close" => {
                // Закрываем меню
                if let Some(message) = q.message.clone() {
                    bot.answer_callback_query(q.id.clone()).await?;
                    bot.delete_message(message.chat.id, message.id).await?;
                }
            },
            "menu_back" => {
                // Возвращаемся в главное меню
                if let Some(message) = q.message.clone() {
                    bot.answer_callback_query(q.id.clone()).await?;
                    bot.delete_message(message.chat.id, message.id).await?;
                    show_main_menu(bot, message, config.clone()).await?;
                }
            },
            _ => {
                // Неизвестный колбэк, просто отвечаем
                bot.answer_callback_query(q.id.clone()).await?;
            }
        }
    }

    Ok(())
}