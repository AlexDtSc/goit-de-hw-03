
# Домашнє завдання. Аналіз даних у PySpark

'''

Домашнє завдання. Аналіз даних у PySpark



Вітаю в першому домашньому завданні! 🙂



Сьогодні ви будете виконувати різноманітні операції обробки даних у Spark, а також розвивати свої аналітичні здібності й навички програмування.

Це завдання допоможе вам засвоїти основні концепції та синтаксис роботи з Apache Spark, та навчитися використовувати ці знання на практиці для обробки даних.



У вас усе вийде! 💪🏼



Початкові дані

Ви працюватимете з трьома вхідними CSV-файлами:

1. users.csv — дані користувачів:

user_id (унікальний ідентифікатор користувача)
name (ім'я користувача)
age (вік користувача)
email (електронна адреса)
2. purchases.csv — дані про покупки:

purchase_id (унікальний ідентифікатор покупки)
user_id (ідентифікатор користувача, який зробив покупку)
product_id (унікальний ідентифікатор продукту)
date (дата покупки)
quantity (кількість одиниць купленого товару)
3. products.csv — інформація про продукти:

product_id (унікальний ідентифікатор продукту)
product_name (назва продукту)
category (категорія продукту)
price (ціна одиниці товару)




Покрокова інструкція виконання



1. Завантажте та прочитайте кожен CSV-файл як окремий DataFrame.

2. Очистіть дані, видаляючи будь-які рядки з пропущеними значеннями.

3. Визначте загальну суму покупок за кожною категорією продуктів.

4. Визначте суму покупок за кожною категорією продуктів для вікової категорії від 18 до 25 включно.

5. Визначте частку покупок за кожною категорією товарів від сумарних витрат для вікової категорії від 18 до 25 років.

6. Виберіть 3 категорії продуктів з найвищим відсотком витрат споживачами віком від 18 до 25 років.

💡 Відсоток потрібно округлити до другого знака після коми.

'''

# Виконати команди в терміналі WSL

'''
source venv/bin/activate
cd ./lecture-3/de-hw-03
python3 hw-03.py
'''

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

## 1. Завантажте та прочитайте кожен CSV-файл як окремий DataFrame.

print("")
print("")
print('#'*10)
print('========Item 1 started ========')
print('#'*10)
print("")


# Створюємо сесію Spark
spark = SparkSession.builder.appName('Goit_DE_hw-03').getOrCreate()

# Завантажуємо датасети в датафрейми
users_df = spark.read.csv('./users.csv', header = True, inferSchema = True)
purchases_df = spark.read.csv('./purchases.csv', header = True, inferSchema = True)
products_df = spark.read.csv('./products.csv', header = True, inferSchema = True)


## 2. Очистіть дані, видаляючи будь-які рядки з пропущеними значеннями.

print("")
print("")
print('#'*10)
print('========Item 2 started========')
print('#'*10)
print("")

users_df = users_df.dropna()
purchases_df = purchases_df.dropna()
products_df = products_df.dropna()


purchases_df.select("quantity").printSchema()
print("-"*6)

products_df.select("price").printSchema()
print("-"*6)


## 3. Визначте загальну суму покупок за кожною категорією продуктів.

print("")
print("")
print('#'*10)
print('========Item 3 started========')
print('#'*10)
print("")

(
purchases_df.join(products_df, purchases_df.product_id == products_df.product_id, "inner")
            .groupBy('category')
            .agg(
                F.round( F.sum(F.col("price") * F.col("quantity") ), 2).alias("total_purchases")
            )
            .show()
)


## 4. Визначте суму покупок за кожною категорією продуктів для вікової категорії від 18 до 25 включно.

print("")
print("")
print('#'*10)
print('========Item 4 started========')
print('#'*10)
print("")


users_df.select("user_id").printSchema()

(
purchases_df.join(products_df, purchases_df.product_id == products_df.product_id, "inner")
            .join(users_df, purchases_df.user_id == users_df.user_id, "inner")
            .where (F.col('age').between(18, 25) ) # .where( (F.col('age') >= 18 ) & (F.col('age') <= 25) ) 
            .groupBy('category')
            .agg(
                F.round( F.sum(F.col("price") * F.col("quantity") ), 2).alias("total_purchases")
            )
            .show()
)


## 5. Визначте частку покупок за кожною категорією товарів від сумарних витрат для вікової категорії від 18 до 25 років.

print("")
print("")
print('#'*10)
print('========Item 5 started========')
print('#'*10)
print("")


total_purchases_all_value = (
purchases_df.join(products_df, purchases_df.product_id == products_df.product_id, "inner")
            .join(users_df, purchases_df.user_id == users_df.user_id, "inner")
            .where (F.col('age').between(18, 25) ) 
            .agg(
                F.round( F.sum(F.col("price") * F.col("quantity") ), 2).alias("total_purchases_all")
            )
            .collect()[0][0]
)

print(f'Загальна сума витрат молоді: {total_purchases_all_value}')

total_purchases_by_category_percent = (
    purchases_df.join(products_df, purchases_df.product_id == products_df.product_id, "inner")
                .join(users_df, purchases_df.user_id == users_df.user_id, "inner")
                .where (F.col('age').between(18, 25) ) # .where( (F.col('age') >= 18 ) & (F.col('age') <= 25) ) 
                .groupBy('category')
                .agg(
                    F.round( F.sum(F.col("price") * F.col("quantity") ), 2).alias("total_purchases")
                )
                # Створюємо нову колонку ДАЛІ по ланцюжку, коли total_purchases вже існує
                .withColumn("percentage", F.round( (F.col("total_purchases") / total_purchases_all_value)* 100, 2) )
)

total_purchases_by_category_percent.show()


## 6. Виберіть 3 категорії продуктів з найвищим відсотком витрат споживачами віком від 18 до 25 років.

print("")
print("")
print('#'*10)
print('========Item 6 started========')
print('#'*10)
print("")


top_three_total_purchases_by_category_percent = (
    total_purchases_by_category_percent
    .orderBy(F.col('percentage').desc())
    .limit(3)
)

top_three_total_purchases_by_category_percent.show()


# Закриваємо сесію Spark
spark.stop()
