mod config;
mod models;
mod handlers;
mod commands;
mod services;

use teloxide::{prelude::*, utils::command::BotCommands};
use log::{info, error, warn};
use std::{sync::Arc, collections::HashMap};
use sqlx::mysql::MySqlPool;
use tokio::sync::Mutex;

use handlers::registration::{RegistrationState, RegistrationStates, start_registration, handle_registration_message, handle_registration_callback};
use handlers::menu::{show_main_menu, handle_menu_callback};
use handlers::documents::{
    handle_document_type_selection, handle_document_selection, handle_back_to_document_types,
    handle_back_to_document_list, handle_status_change, handle_get_pdf,
    handle_status_signed, handle_status_declined, handle_resend_document, handle_back_to_document_details
};
use handlers::document_callback::handle_document_callback;
use services::web::server_main;

#[derive(BotCommands, Clone)]
#[command(rename_rule = "lowercase", description = "Доступные команды:")]
enum Command {
    #[command(description = "Запустить бота")]
    Start,
    #[command(description = "Показать текст помощи")]
    Help,
    #[command(description = "Открыть меню")]
    Menu,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Инициализация логгера с детальным форматом времени
    if std::env::var("RUST_LOG").is_err() {
        //std::env::set_var("RUST_LOG", "debug,actix_web=debug,tg_bot_rust=trace");
        std::env::set_var("RUST_LOG", "info,hyper=warn,reqwest=warn,tg_bot_rust=debug");
    }
    // Настраиваем env_logger с детальным форматом времени
    env_logger::Builder::from_default_env()
        .format(|buf, record| {
            use std::io::Write;
            use chrono::Local;
            writeln!(
                buf,
                "{} {} [{}] {}",
                Local::now().format("%Y-%m-%d %H:%M:%S%.3f"),
                record.level(),
                record.target(),
                record.args()
            )
        })
        .init();
    info!("Запуск бота...");

    // Загрузка конфигурации
    let config = config::load_config();

    // Создание URL подключения к базе данных
    let database_url = format!(
        "mysql://{}:{}@{}/{}",
        config.db.user, config.db.password, config.db.host, config.db.database
    );

    // Подключение к базе данных
    let pool = models::create_connection_pool(&database_url).await?;
    let pool = Arc::new(pool);

    // Создаем глобальное хранилище состояний регистрации
    let registration_states = Arc::new(Mutex::new(HashMap::<i64, RegistrationState>::new()));

    // Создание бота
    let bot = Bot::new(&config.tg_bot.token);
    let config_arc = Arc::new(config);
    
    // Создаем клоны для веб-сервера
    let pool_for_web = pool.clone();
    let config_for_web = config_arc.clone();
    let bot_for_web = bot.clone();

    // Создаем необходимые таблицы для отслеживания дубликатов запросов и сообщений
    let tables_setup = sqlx::query(r#"
        CREATE TABLE IF NOT EXISTS request_cache (
            id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
            request_key VARCHAR(255) NOT NULL,
            created_at DATETIME NOT NULL,
            INDEX idx_request_key (request_key),
            INDEX idx_created_at (created_at)
        );
        
        CREATE TABLE IF NOT EXISTS message_log (
            id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
            message_key VARCHAR(255) NOT NULL,
            sent_at DATETIME NOT NULL,
            INDEX idx_message_key (message_key),
            INDEX idx_sent_at (sent_at)
        );
    "#).execute(pool.as_ref()).await;

    // Настройка очистки устаревших записей в кеше запросов и логе сообщений
    if let Err(e) = tables_setup {
        warn!("Не удалось создать таблицы для кеша: {}", e);
    }

    // Запуск фоновой задачи для очистки устаревших записей
    let cleanup_pool = pool.clone();
    tokio::spawn(async move {
        let cleanup_interval = tokio::time::Duration::from_secs(3600); // Каждый час
        let mut interval = tokio::time::interval(cleanup_interval);
        
        loop {
            interval.tick().await;
            
            info!("Запуск очистки устаревших записей в кеше");
            
            // Удаляем устаревшие записи из таблицы request_cache
            if let Err(e) = sqlx::query("DELETE FROM request_cache WHERE created_at < DATE_SUB(NOW(), INTERVAL 1 DAY)")
                .execute(cleanup_pool.as_ref())
                .await
            {
                warn!("Ошибка при очистке request_cache: {}", e);
            }
            
            // Удаляем устаревшие записи из таблицы message_log
            if let Err(e) = sqlx::query("DELETE FROM message_log WHERE sent_at < DATE_SUB(NOW(), INTERVAL 1 DAY)")
                .execute(cleanup_pool.as_ref())
                .await
            {
                warn!("Ошибка при очистке message_log: {}", e);
            }
        }
    });

    info!("Таблицы для дедупликации запросов и сообщений настроены");

    // Создаем диспетчер с обработчиками
    let handler = dptree::entry()
        .branch(
            Update::filter_message()
                .branch(
                    dptree::filter_map(|msg: Message, pool: Arc<MySqlPool>| {
                        // Фильтр для команды /start только для незарегистрированных пользователей
                        if let Some(text) = msg.text() {
                            if text == "/start" {
                                if let Some(user) = msg.from() {
                                    let user_id = user.id.0 as i64;
                                    let future = models::find_user(&pool, user_id);
                                    let result = futures::executor::block_on(future);
                                    if result.map_or(true, |opt| opt.is_none()) {
                                        return Some(msg);
                                    }
                                }
                            }
                        }
                        None
                    })
                        .endpoint(start_registration)
                )
                .branch(
                    dptree::entry()
                        .filter_command::<Command>()
                        .endpoint(handle_command)
                )
                .branch(
                    dptree::filter_map(|msg: Message, states: Arc<Mutex<RegistrationStates>>| {
                        // Фильтр для сообщений во время регистрации
                        if let Some(user) = msg.from() {
                            let user_id = user.id.0 as i64;
                            let states = futures::executor::block_on(states.lock());
                            if states.contains_key(&user_id) {
                                return Some(msg);
                            }
                        }
                        None
                    })
                        .endpoint(handle_registration_message)
                )
        )
        .branch(
            Update::filter_callback_query()
                .branch(
                    dptree::filter_map(|q: CallbackQuery, states: Arc<Mutex<RegistrationStates>>| {
                        // Фильтр для колбэков во время регистрации
                        let user_id = q.from.id.0 as i64;
                        let states = futures::executor::block_on(states.lock());
                        if states.contains_key(&user_id) {
                            return Some(q);
                        }
                        None
                    })
                        .endpoint(handle_registration_callback)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков меню
                        if let Some(data) = &q.data {
                            return data.starts_with("menu_");
                        }
                        false
                    })
                        .endpoint(handle_menu_callback)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков документов (yes/no/done)
                        if let Some(data) = &q.data {
                            return data.starts_with("document/");
                        }
                        false
                    })
                        .endpoint(handle_document_callback)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков выбора типа документа
                        if let Some(data) = &q.data {
                            return data.starts_with("doc_type_");
                        }
                        false
                    })
                        .endpoint(handle_document_type_selection)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков выбора документа
                        if let Some(data) = &q.data {
                            return data.starts_with("doc_select_");
                        }
                        false
                    })
                        .endpoint(handle_document_selection)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков возврата к типам документов
                        if let Some(data) = &q.data {
                            return data == "doc_back_to_types";
                        }
                        false
                    })
                        .endpoint(handle_back_to_document_types)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков возврата к списку документов
                        if let Some(data) = &q.data {
                            return data.starts_with("doc_back_to_list_");
                        }
                        false
                    })
                        .endpoint(handle_back_to_document_list)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков возврата к деталям документа
                        if let Some(data) = &q.data {
                            return data.starts_with("doc_back_to_details_");
                        }
                        false
                    })
                        .endpoint(handle_back_to_document_details)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков изменения статуса документа
                        if let Some(data) = &q.data {
                            return data.starts_with("doc_status_change_");
                        }
                        false
                    })
                        .endpoint(handle_status_change)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков получения PDF-документа
                        if let Some(data) = &q.data {
                            return data.starts_with("doc_get_pdf_");
                        }
                        false
                    })
                        .endpoint(handle_get_pdf)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков повторной отправки документа
                        if let Some(data) = &q.data {
                            return data.starts_with("doc_resend_");
                        }
                        false
                    })
                        .endpoint(handle_resend_document)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков подписания документа
                        if let Some(data) = &q.data {
                            return data.starts_with("doc_status_signed_");
                        }
                        false
                    })
                        .endpoint(handle_status_signed)
                )
                .branch(
                    dptree::filter(|q: CallbackQuery| {
                        // Фильтр для колбэков отклонения документа
                        if let Some(data) = &q.data {
                            return data.starts_with("doc_status_declined_");
                        }
                        false
                    })
                        .endpoint(handle_status_declined)
                )
        );

    // Создаём задачу для запуска бота
    let bot_task = tokio::spawn(async move {
        info!("Запускаем телеграм-бота");
        Dispatcher::builder(bot, handler)
            .dependencies(dptree::deps![
                config_arc.clone(),
                pool.clone(),
                registration_states
            ])
            .enable_ctrlc_handler()
            .build()
            .dispatch()
            .await;
    });

    // Запускаем веб-сервер в основном потоке (избегаем проблем с Send)
    info!("Запускаем веб-сервер");
    if let Err(e) = server_main(pool_for_web, config_for_web, bot_for_web).await {
        error!("Ошибка в веб-сервере: {}", e);
    }

    // Ждём завершения задачи бота
    let _ = bot_task.await;

    Ok(())
}

async fn handle_command(
    bot: Bot,
    msg: Message,
    cmd: Command,
    config: Arc<config::Config>,
    pool: Arc<MySqlPool>,
) -> anyhow::Result<()> {
    let user_id = msg.from().unwrap().id.0 as i64;

    match cmd {
        Command::Start => {
            info!("Получена команда /start от пользователя {}", user_id);

            if let Ok(Some(name)) = models::find_user(&pool, user_id).await {
                info!("Пользователь {} уже зарегистрирован как {}", user_id, name);
                bot.send_message(
                    msg.chat.id,
                    format!("Добро пожаловать обратно, {}!", name),
                ).await?;

                // Показываем меню после приветствия
                //show_main_menu(bot, msg, Arc::clone(&config)).await?;
            } else {
                // Этот случай не должен выполняться, так как /start для незарегистрированных
                // перехватывается другим обработчиком, но оставим для надежности
                info!("Пользователь {} не зарегистрирован", user_id);
                bot.send_message(
                    msg.chat.id,
                    "Вы еще не зарегистрированы. Введите пароль для начала регистрации.",
                ).await?;
            }
        }
        Command::Help => {
            info!("Получена команда /help от пользователя {}", user_id);
            bot.send_message(
                msg.chat.id,
                Command::descriptions().to_string(),
            ).await?;
        }
        Command::Menu => {
            info!("Получена команда /menu от пользователя {}", user_id);

            // Проверяем, является ли пользователь администратором
            if config.tg_bot.admin_ids.contains(&user_id) {
                // Отображаем главное меню только для администраторов
                show_main_menu(bot, msg, Arc::clone(&config)).await?;
            } else {
                // Сообщаем, что доступ ограничен
                bot.send_message(
                    msg.chat.id,
                    "У вас нет доступа к этой команде. Только администраторы могут использовать меню.",
                ).await?;
                info!("Отказано в доступе к меню пользователю {}, не являющемуся администратором", user_id);
            }
        }
    }

    Ok(())
}