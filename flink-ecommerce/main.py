from faker import Faker
from confluent_kafka import SerializingProducer
import random
from datetime import datetime
import time
import json


fake = Faker()

def generate_sales_transactions():
    user = fake.simple_profile()

    transaction = {
                    "transactionId": fake.uuid4(),
                    "productId": random.choice(['P001', 'P002', 'P003', 'P004', 'P005', 'P006']), 
                    "productName": random.choice(['Laptop', 'Smartphone', 'Tablet', 'Headphones', 'Smartwatch', 'Camera']),
                    'productCategory': random.choice(['Electronics', 'Accessories', 'Gadgets', 'Home Appliances', 'Sports', 'Fashion']),
                    'productPrice': round(random.uniform(10, 10000), 2),
                    'productQuantity': random.randint(1, 10),
                    'productBrand': random.choice(['Apple', 'Samsung', 'Oneplus', 'MI', 'Sony', 'LG']),
                    'currency': random.choice(['USD', 'EUR', 'AUD']),
                    'customerId': user['username'],
                    'transactionDate': datetime.now().isoformat(),
                    'paymentMethod': random.choice(['credit_card', 'debit_card', 'online_transfer'])
    }

    return transaction

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message successfully delivered to {msg.topic()} [{msg.partition()}]")

def main():
         topic = 'financial_transactions'
         producer = SerializingProducer({
             'bootstrap.servers': 'localhost:9092'
         })

         curr_time = datetime.now()

         while (datetime.now() - curr_time).seconds < 120:
            try:
                   
                transaction = generate_sales_transactions()
                transaction['totalAmount'] = transaction['productPrice'] * transaction['productQuantity']

                print(transaction)

                producer.produce(topic=topic, 
                                 key=transaction['transactionId'], 
                                 value=json.dumps(transaction).encode('utf-8'),
                                 on_delivery=delivery_report)
                producer.poll(0)

                # wait for 5 seconds before sending the next transaction
                time.sleep(5)
            except BufferError:
                print("buffer full! Waiting...")
                time.sleep(1)
            
            except Exception as e:
                print(f"Error generating transaction: {e}")
                continue

if __name__ == "__main__":
    main()
