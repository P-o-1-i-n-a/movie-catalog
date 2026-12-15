from sqlalchemy import text
from app.database.database import engine

try:
    with engine.connect() as connection:
        result = connection.execute(
            text("SELECT id, name FROM genres")
        )

        print("Подключение успешно!")
        print("Жанры в базе:")

        for row in result:
            print(row)

except Exception as error:
    print("Ошибка:")
    print(error)