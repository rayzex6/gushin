# clear_db.py
import os
import sqlite3
import shutil
from pathlib import Path

# Определяем пути так же, как в server.py
BASE_DIR = Path(__file__).parent.resolve()
DATA_DIR = BASE_DIR / "server_data"
FILES_DIR = DATA_DIR / "files"
DB_PATH = DATA_DIR / "database.db"


def clear_database():
    print("⚠️  ВНИМАНИЕ! Вы собираетесь полностью очистить базу данных.")
    print("Все студенты, их отправки и загруженные файлы будут удалены навсегда.")
    confirm = input("Вы уверены, что хотите продолжить? (введите 'ДА' для подтверждения): ")

    if confirm.strip().upper() != "ДА":
        print("Отменено. База данных осталась без изменений.")
        return

    print("\nОчистка...")

    # 1. Очищаем базу данных
    if DB_PATH.exists():
        try:
            conn = sqlite3.connect(DB_PATH)
            cursor = conn.cursor()

            # Удаляем данные из всех таблиц
            cursor.execute("DELETE FROM files")
            cursor.execute("DELETE FROM submissions")
            cursor.execute("DELETE FROM participants")

            # Сбрасываем автоинкремент (чтобы ID начинались с 1)
            cursor.execute("DELETE FROM sqlite_sequence WHERE name='files'")
            cursor.execute("DELETE FROM sqlite_sequence WHERE name='submissions'")
            cursor.execute("DELETE FROM sqlite_sequence WHERE name='participants'")

            conn.commit()
            conn.close()
            print("✅ База данных (database.db) успешно очищена.")
        except Exception as e:
            print(f"❌ Ошибка при очистке базы данных: {e}")
    else:
        print("ℹ️ Файл базы данных не найден (возможно, он еще не создан).")

    # 2. Удаляем физические файлы
    if FILES_DIR.exists():
        try:
            # Удаляем всё содержимое папки files
            deleted_count = 0
            for item in FILES_DIR.iterdir():
                if item.is_file():
                    item.unlink()
                    deleted_count += 1
                elif item.is_dir():
                    shutil.rmtree(item)

            print(f"✅ Папка с файлами (server_data/files) очищена. Удалено файлов: {deleted_count}.")
        except Exception as e:
            print(f"❌ Ошибка при очистке папки с файлами: {e}")
    else:
        print("ℹ️ Папка с файлами не найдена.")

    print("\n🎉 Готово! База данных и файлы полностью очищены.")


if __name__ == "__main__":
    clear_database()