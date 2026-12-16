
import csv
import os

# Output directory on the Linux VM
OUTPUT_DIR = "/home/hduser/ecommerce_project/data/raw_sample_1m"

# Small test dataset
CUSTOMER_COUNT = 100
PRODUCT_COUNT = 50
ORDER_COUNT = 1000000

if not os.path.exists(OUTPUT_DIR):
    os.makedirs(OUTPUT_DIR)

# Generate customers
with open(os.path.join(OUTPUT_DIR, "customers.csv"), "wb") as file:
    writer = csv.writer(file)
    writer.writerow(["customer_id", "customer_name", "city"])

    for i in range(1, CUSTOMER_COUNT + 1):
        writer.writerow([
            i,
            "Customer_" + str(i),
            "City_" + str((i % 10) + 1)
        ])

# Generate products
with open(os.path.join(OUTPUT_DIR, "products.csv"), "wb") as file:
    writer = csv.writer(file)
    writer.writerow(["product_id", "product_name", "price"])

    for i in range(1, PRODUCT_COUNT + 1):
        writer.writerow([
            i,
            "Product_" + str(i),
            (i * 100)
        ])

# Generate orders
with open(os.path.join(OUTPUT_DIR, "orders.csv"), "wb") as file:
    writer = csv.writer(file)
    writer.writerow([
        "order_id", "customer_id", "product_id", "quantity"
    ])

    for i in range(1, ORDER_COUNT + 1):
        customer_id = ((i - 1) % CUSTOMER_COUNT) + 1
        product_id = ((i - 1) % PRODUCT_COUNT) + 1

        writer.writerow([
            i,
            customer_id,
            product_id,
            ((i % 5) + 1)
        ])

print("Test datasets generated successfully")
