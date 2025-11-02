"""
Главный файл приложения - точка входа Telegram-бота
Инициализирует бота, диспетчер, планировщик и запускает обработку сообщений
"""
import asyncio
import logging
import sys
from datetime import datetime, timedelta
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
import pytz

from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.fsm.storage.memory import MemoryStorage

from config import (
    BOT_TOKEN, TIMEZONE, LOG_LEVEL, LOG_FILE,
    BUDGET_REMINDER_DAYS, BUDGET_REMINDER_TIME_10, BUDGET_REMINDER_TIME_25
)
from database import db_manager
import handlers.start as start
import handlers.budget_reminders as budget_reminders  
import handlers.notes as notes
from utils.scheduler_utils import restore_reminders, cleanup_old_data
from reminders import send_budget_reminder

# Настройка логирования
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE, encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)

# Инициализация бота и диспетчера
bot = Bot(
    token=BOT_TOKEN,
    default=DefaultBotProperties(parse_mode=ParseMode.HTML)
)

# Используем MemoryStorage для FSM состояний
storage = MemoryStorage()
dp = Dispatcher(storage=storage)

from scheduler import scheduler

async def setup_budget_reminders():
    """Настройка ежемесячных напоминаний о бюджете"""
    try:
        # Настраиваем напоминание на 10 число в 17:00
        hour_10, minute_10 = map(int, BUDGET_REMINDER_TIME_10.split(':'))
        scheduler.add_job(
            send_budget_reminder,
            trigger=CronTrigger(day=10, hour=hour_10, minute=minute_10),
            args=[bot, "budget_10"],
            id="budget_reminder_10",
            name="Напоминание о бюджете 10 числа",
            replace_existing=True
        )
        logger.info(f"Настроено напоминание о бюджете на 10 число в {BUDGET_REMINDER_TIME_10}")
        
        # Настраиваем напоминание на 25 число в 17:00
        hour_25, minute_25 = map(int, BUDGET_REMINDER_TIME_25.split(':'))
        scheduler.add_job(
            send_budget_reminder,
            trigger=CronTrigger(day=25, hour=hour_25, minute=minute_25),
            args=[bot, "budget_25"],
            id="budget_reminder_25",
            name="Напоминание о бюджете 25 числа",
            replace_existing=True
        )
        logger.info(f"Настроено напоминание о бюджете на 25 число в {BUDGET_REMINDER_TIME_25}")
        
        # Новые регулярные напоминания: кредиты
        # 1) Последний день месяца в 10:00 — ипотека ПИК
        scheduler.add_job(
            send_budget_reminder,
            trigger=CronTrigger(day='last', hour=10, minute=0),
            args=[bot, "budget_lastday"],
            id="budget_reminder_lastday_10_00",
            name="Оплата ипотеки ПИК (последний день месяца, 10:00)",
            replace_existing=True
        )
        logger.info("Настроено напоминание об оплате (последний день месяца, 10:00)")

        # 2) 15 число каждого месяца в 10:00 — ипотека Колпино
        scheduler.add_job(
            send_budget_reminder,
            trigger=CronTrigger(day=15, hour=10, minute=0),
            args=[bot, "budget_15"],
            id="budget_reminder_15_10_00",
            name="Оплата ипотеки Колпино (15 число, 10:00)",
            replace_existing=True
        )
        logger.info("Настроено напоминание об оплате (15 число, 10:00)")

        # 3) 17 число каждого месяца в 10:00 — кредит ДОМ РФ
        scheduler.add_job(
            send_budget_reminder,
            trigger=CronTrigger(day=17, hour=10, minute=0),
            args=[bot, "budget_17"],
            id="budget_reminder_17_10_00",
            name="Оплата кредита ДОМ РФ (17 число, 10:00)",
            replace_existing=True
        )
        logger.info("Настроено напоминание об оплате (17 число, 10:00)")
            
    except Exception as e:
        logger.error(f"Ошибка настройки напоминаний о бюджете: {e}")

async def setup_periodic_tasks():
    """Настройка периодических задач"""
    try:
        # Очистка старых данных каждый день в 02:00
        scheduler.add_job(
            cleanup_old_data,
            trigger=CronTrigger(hour=2, minute=0),
            args=[db_manager],
            id="cleanup_old_data",
            name="Очистка старых данных",
            replace_existing=True
        )
        
        logger.info("Настроены периодические задачи")
        
    except Exception as e:
        logger.error(f"Ошибка настройки периодических задач: {e}")

async def on_startup():
    """Функция, выполняемая при запуске бота"""
    try:
        logger.info("Запуск Telegram-бота...")
        
        # Инициализация базы данных
        await db_manager.init_database()
        logger.info("База данных инициализирована")
        
        # Настройка планировщика
        scheduler.start()
        logger.info("Планировщик запущен")
        
        # Настройка напоминаний о бюджете
        await setup_budget_reminders()
        
        # Настройка периодических задач
        await setup_periodic_tasks()
        
        # Устанавливаем глобальный экземпляр бота для планировщика
        from utils.scheduler_utils import set_bot_instance
        set_bot_instance(bot)
        
        # Восстановление активных напоминаний из БД
        await restore_reminders(scheduler, bot)
        
        # Отправляем пропущенные напоминания существующим пользователям (которые уже запускали /start)
        # Новым пользователям пропущенные напоминания придут только после команды /start
        from utils.scheduler_utils import send_missed_reminders
        existing_users = await db_manager.get_existing_users()
        if existing_users:
            logger.info(f"Отправка пропущенных напоминаний {len(existing_users)} существующим пользователям")
            for user_id in existing_users:
                try:
                    await send_missed_reminders(bot, user_id)
                except Exception as e:
                    logger.error(f"Ошибка отправки пропущенных напоминаний пользователю {user_id}: {e}")
        else:
            logger.info("Нет существующих пользователей для отправки пропущенных напоминаний")
        
        # Новым пользователям пропущенные напоминания будут отправлены после команды /start (см. handlers/start.py)
        logger.info("Бот успешно запущен и готов к работе!")
        
    except Exception as e:
        logger.error(f"Ошибка при запуске бота: {e}")
        raise

async def on_shutdown():
    """Функция, выполняемая при остановке бота"""
    try:
        logger.info("Остановка бота...")
        
        # Остановка планировщика
        scheduler.shutdown(wait=True)
        logger.info("Планировщик остановлен")
        
        # Закрытие сессии бота
        await bot.session.close()
        logger.info("Сессия бота закрыта")
        
        logger.info("Бот успешно остановлен")
        
    except Exception as e:
        logger.error(f"Ошибка при остановке бота: {e}")

def register_handlers():
    """Регистрация всех обработчиков"""
    try:
        # Регистрируем обработчики команд
        dp.include_router(start.router)
        dp.include_router(budget_reminders.router)
        dp.include_router(notes.router)
        
        logger.info("Обработчики зарегистрированы")
        
    except Exception as e:
        logger.error(f"Ошибка регистрации обработчиков: {e}")
        raise

async def main():
    """Главная функция приложения"""
    try:
        # Регистрируем обработчики
        register_handlers()
        
        # Выполняем действия при запуске
        await on_startup()
        
        # Запускаем бота
        await dp.start_polling(bot)
        
    except KeyboardInterrupt:
        logger.info("Получен сигнал остановки")
    except Exception as e:
        logger.error(f"Критическая ошибка: {e}")
    finally:
        # Выполняем действия при остановке
        await on_shutdown()

if __name__ == "__main__":
    try:
        # Проверяем наличие токена
        if not BOT_TOKEN or BOT_TOKEN == "your_telegram_bot_token_here":
            print("❌ ОШИБКА: Необходимо установить реальный BOT_TOKEN в файле .env")
            print("   Получите токен у @BotFather в Telegram")
            sys.exit(1)
        
        # Запускаем бота
        asyncio.run(main())
        
    except Exception as e:
        logger.error(f"Ошибка запуска приложения: {e}")
        sys.exit(1)
