use teloxide::{prelude::*, types::{InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery}};
use sqlx::mysql::MySqlPool;
use anyhow::Result;
use std::sync::Arc;
use log::info;

use crate::models;

// Структура для хранения состояния регистрации
#[derive(Clone, Default, Debug)]
pub struct RegistrationState {
    pub waiting_for_password: bool,
    pub waiting_for_name: bool,
    pub name: Option<String>,
    pub options: Vec<String>,
    pub finished: bool,
}

// Создаем тип для глобального хранилища состояний
pub type RegistrationStates = std::collections::HashMap<i64, RegistrationState>;

// Функция для начала процесса регистрации
pub async fn start_registration(
    bot: Bot,
    msg: Message,
    states: Arc<tokio::sync::Mutex<RegistrationStates>>,
) -> Result<()> {
    let user_id = msg.from().unwrap().id.0 as i64;

    info!("Начало процесса регистрации для пользователя {}", user_id);

    // Инициализируем состояние регистрации
    let mut states = states.lock().await;
    states.insert(user_id, RegistrationState {
        waiting_for_password: true,
        ..Default::default()
    });

    bot.send_message(msg.chat.id, "Введите пароль").await?;

    Ok(())
}

// Обработка текстовых сообщений во время регистрации
pub async fn handle_registration_message(
    bot: Bot,
    msg: Message,
    states: Arc<tokio::sync::Mutex<RegistrationStates>>,
    _pool: Arc<MySqlPool>,  // Добавили подчеркивание здесь
) -> Result<()> {
    if let Some(text) = msg.text() {
        let user_id = msg.from().unwrap().id.0 as i64;
        let mut states = states.lock().await;

        if let Some(state) = states.get_mut(&user_id) {
            if state.waiting_for_password {
                // Проверка пароля
                if text == "ztta" {
                    info!("Пользователь {} ввел правильный пароль", user_id);
                    state.waiting_for_password = false;
                    state.waiting_for_name = true;
                    bot.send_message(
                        msg.chat.id,
                        "Введите ваше имя в формате: ФамилияИ.О.",
                    ).await?;
                } else {
                    info!("Пользователь {} ввел неправильный пароль", user_id);
                    bot.send_message(
                        msg.chat.id,
                        "Неверный пароль. Попробуйте еще раз.",
                    ).await?;
                }
            } else if state.waiting_for_name {
                // Сохранение имени
                info!("Пользователь {} ввел имя: {}", user_id, text);
                state.name = Some(text.to_string());
                state.waiting_for_name = false;

                // Создание клавиатуры с опциями
                let keyboard = InlineKeyboardMarkup::new([
                    [InlineKeyboardButton::callback(
                        "Получать уведомления",
                        "option_notification",
                    )],
                    [InlineKeyboardButton::callback(
                        "Профиль в 1с зарегистрирован",
                        "option_registration",
                    )],
                    [InlineKeyboardButton::callback(
                        "Далее",
                        "registration_next",
                    )],
                ]);

                bot.send_message(msg.chat.id, "Выберите опции")
                    .reply_markup(keyboard)
                    .await?;
            }
        }
    }

    Ok(())
}

// Обработка колбэков кнопок
pub async fn handle_registration_callback(
    bot: Bot,
    q: CallbackQuery,
    states: Arc<tokio::sync::Mutex<RegistrationStates>>,
    pool: Arc<MySqlPool>,
) -> Result<()> {
    if let Some(data) = &q.data {
        let user_id = q.from.id.0 as i64;
        let mut states = states.lock().await;

        if let Some(state) = states.get_mut(&user_id) {
            match data.as_str() {
                "option_notification" => {
                    // Добавление/удаление опции уведомлений
                    if state.options.contains(&"notification".to_string()) {
                        state.options.retain(|x| x != "notification");
                    } else {
                        state.options.push("notification".to_string());
                    }

                    info!("Пользователь {} изменил опцию уведомлений", user_id);

                    // Обновление клавиатуры
                    let keyboard = get_options_keyboard(state);

                    // Отвечаем на колбэк
                    bot.answer_callback_query(q.id.clone()).await?;

                    // Изменяем сообщение с обновленной клавиатурой
                    if let Some(message) = q.message.clone() {
                        bot.edit_message_reply_markup(message.chat.id, message.id)
                            .reply_markup(keyboard)
                            .await?;
                    }
                }
                "option_registration" => {
                    // Добавление/удаление опции регистрации
                    if state.options.contains(&"registration".to_string()) {
                        state.options.retain(|x| x != "registration");
                    } else {
                        state.options.push("registration".to_string());
                    }

                    info!("Пользователь {} изменил опцию регистрации", user_id);

                    // Обновление клавиатуры
                    let keyboard = get_options_keyboard(state);

                    // Отвечаем на колбэк
                    bot.answer_callback_query(q.id.clone()).await?;

                    // Изменяем сообщение с обновленной клавиатурой
                    if let Some(message) = q.message.clone() {
                        bot.edit_message_reply_markup(message.chat.id, message.id)
                            .reply_markup(keyboard)
                            .await?;
                    }
                }
                "registration_next" => {
                    // Переход к предварительному просмотру
                    info!("Пользователь {} переходит к предпросмотру регистрации", user_id);

                    let preview_text = get_preview_text(state);
                    let keyboard = InlineKeyboardMarkup::new([
                        [InlineKeyboardButton::callback(
                            "Изменить Имя",
                            "change_name",
                        )],
                        [InlineKeyboardButton::callback(
                            "Изменить опции",
                            "change_options",
                        )],
                        [InlineKeyboardButton::callback(
                            "Готово",
                            "registration_done",
                        )],
                    ]);

                    // Отвечаем на колбэк
                    bot.answer_callback_query(q.id.clone()).await?;

                    // Отправляем новое сообщение с предварительным просмотром
                    if let Some(message) = q.message.clone() {
                        bot.delete_message(message.chat.id, message.id).await?;
                        bot.send_message(message.chat.id, preview_text)
                            .parse_mode(teloxide::types::ParseMode::Html)
                            .reply_markup(keyboard)
                            .await?;
                    }
                }
                "change_name" => {
                    // Возврат к вводу имени
                    info!("Пользователь {} изменяет имя", user_id);

                    state.waiting_for_name = true;

                    // Отвечаем на колбэк
                    bot.answer_callback_query(q.id.clone()).await?;

                    // Отправляем новое сообщение для ввода имени
                    if let Some(message) = q.message.clone() {
                        bot.delete_message(message.chat.id, message.id).await?;
                        bot.send_message(
                            message.chat.id,
                            "Введите ваше имя в формате: ФамилияИ.О.",
                        ).await?;
                    }
                }
                "change_options" => {
                    // Возврат к выбору опций
                    info!("Пользователь {} изменяет опции", user_id);

                    let keyboard = get_options_keyboard(state);

                    // Отвечаем на колбэк
                    bot.answer_callback_query(q.id.clone()).await?;

                    // Изменяем сообщение с обновленной клавиатурой
                    if let Some(message) = q.message.clone() {
                        bot.delete_message(message.chat.id, message.id).await?;
                        bot.send_message(message.chat.id, "Выберите опции")
                            .reply_markup(keyboard)
                            .await?;
                    }
                }
                "registration_done" => {
                    // Завершение регистрации
                    if let Some(name) = &state.name {
                        info!("Завершение регистрации пользователя {} с именем {}", user_id, name);

                        // Сохранение пользователя в базе данных
                        models::create_user(&pool, user_id, name).await?;

                        // Отвечаем на колбэк
                        bot.answer_callback_query(q.id.clone()).await?;

                        // Отправляем сообщение о успешной регистрации
                        if let Some(message) = q.message.clone() {
                            bot.delete_message(message.chat.id, message.id).await?;
                            bot.send_message(
                                message.chat.id,
                                "Вы успешно зарегистрированы",
                            ).await?;
                        }

                        // Удаляем состояние регистрации
                        states.remove(&user_id);
                    }
                }
                _ => {}
            }
        }
    }

    Ok(())
}

// Вспомогательная функция для создания клавиатуры с опциями
fn get_options_keyboard(state: &RegistrationState) -> InlineKeyboardMarkup {
    InlineKeyboardMarkup::new([
        [InlineKeyboardButton::callback(
            if state.options.contains(&"notification".to_string()) {
                "✓ Получать уведомления"
            } else {
                "Получать уведомления"
            },
            "option_notification",
        )],
        [InlineKeyboardButton::callback(
            if state.options.contains(&"registration".to_string()) {
                "✓ Профиль в 1с зарегистрирован"
            } else {
                "Профиль в 1с зарегистрирован"
            },
            "option_registration",
        )],
        [InlineKeyboardButton::callback(
            "Далее",
            "registration_next",
        )],
    ])
}

// Вспомогательная функция для создания текста предварительного просмотра
fn get_preview_text(state: &RegistrationState) -> String {
    let mut preview_text = format!("<u>Вы ввели</u>:\n\n<b>Имя</b>: {}\n<b>Опции</b>:\n",
                                   state.name.as_ref().unwrap_or(&"".to_string()));

    for option in &state.options {
        if option == "notification" {
            preview_text.push_str("• Получать уведомления\n");
        } else if option == "registration" {
            preview_text.push_str("• Профиль в 1с зарегистрирован\n");
        }
    }

    preview_text
}