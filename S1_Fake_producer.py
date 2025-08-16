from faker import Faker
from confluent_kafka import Producer
import json
import random

fake = Faker()

def read_config():
  # reads the client configuration from client.properties
  # and returns it as a key-value map
  config = {}
  with open("C:\\Users\\Jimson\\Documents\\Python Scripts\\ccloud-python-client\\client.properties") as fh:
    for line in fh:
      line = line.strip()
      if len(line) != 0 and line[0] != "#":
        parameter, value = line.strip().split('=', 1)
        config[parameter] = value.strip()
  return config

def produce(topic, config):
    # creates a new producer instance   
    producer = Producer(config)
    # produce a fake data using the Faker library for a mimicing stream of data for e commerce application every 5 seconds
    email= fake.email()
    name = fake.name()
    address = fake.address()
    product = fake.word()
    price = fake.random_number(digits=5)
    productid= random.choice(['P001', 'P002', 'P003', 'P004', 'P005', 'P006', 'P007', 'P008', 'P009', 'P010'])
    date= fake.date_time_this_year().strftime("%Y-%m-%d %H:%M:%S")

    # produces a sample message 
    key= f'{email}:{name}'
    value = json.dumps({
        "email": email,
        "name": name,
        "address": address, 
        "product": product,
        "price": price,
        "productid": productid,
        "date": date
    })
    producer.produce(topic, key=key, value=value)
    print(f"Produced message to topic {topic}: key = {key:12} value = {value:12}")

    # send any outstanding or buffered messages to the Kafka broker
    producer.flush()
    


def main():
  config = read_config()
  print(config)
  topic = "E-com"
  i=1

  while True:
    produce(topic, config)
    if i< 1000:  # Limit to 10 messages for demonstration
      i += 1    
    else:
      break



if __name__ == "__main__":
  main()
