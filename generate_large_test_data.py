#!/usr/bin/env python3
"""
Generate Large Test Data for ETL Pipeline
Creates CSV files with thousands of rows for realistic testing
"""

import pandas as pd
import numpy as np
import random
from datetime import datetime, timedelta
from pathlib import Path
import json
from faker import Faker
import uuid

# Initialize Faker for realistic data generation
fake = Faker()

def generate_customer_data(num_rows=5000):
    """Generate customer data with realistic patterns."""
    print(f"Generating {num_rows} customer records...")
    
    data = []
    for i in range(num_rows):
        # Create some realistic patterns
        is_vip = random.random() < 0.1  # 10% VIP customers
        age_group = random.choices(['18-25', '26-35', '36-45', '46-55', '56-65', '65+'], 
                                 weights=[15, 25, 20, 15, 15, 10])[0]
        
        customer = {
            'customer_id': f"CUST_{i+1:06d}",
            'name': fake.name(),
            'email': fake.email(),
            'phone': fake.phone_number(),
            'age': random.randint(18, 80),
            'age_group': age_group,
            'city': fake.city(),
            'state': fake.state(),
            'country': fake.country(),
            'registration_date': fake.date_between(start_date='-5y', end_date='today'),
            'last_login': fake.date_time_between(start_date='-1y', end_date='now'),
            'total_orders': random.randint(0, 50) if not is_vip else random.randint(20, 200),
            'total_spent': round(random.uniform(0, 5000), 2) if not is_vip else round(random.uniform(1000, 25000), 2),
            'is_vip': is_vip,
            'preferred_category': random.choices(['Electronics', 'Clothing', 'Books', 'Home', 'Sports', 'Beauty'], 
                                               weights=[25, 20, 15, 15, 15, 10])[0],
            'satisfaction_score': random.randint(1, 5),
            'notes': fake.text(max_nb_chars=100) if random.random() < 0.3 else None
        }
        data.append(customer)
    
    return pd.DataFrame(data)

def generate_sales_data(num_rows=8000):
    """Generate sales data with seasonal patterns and trends."""
    print(f"Generating {num_rows} sales records...")
    
    # Create product catalog
    products = [
        {'id': f"PROD_{i+1:04d}", 'name': fake.catch_phrase(), 'category': cat, 'base_price': price}
        for i, (cat, price) in enumerate([
            ('Electronics', random.uniform(50, 2000)),
            ('Clothing', random.uniform(20, 500)),
            ('Books', random.uniform(10, 100)),
            ('Home', random.uniform(30, 800)),
            ('Sports', random.uniform(25, 600)),
            ('Beauty', random.uniform(15, 300))
        ] * 200)  # 1200 products
    ]
    
    data = []
    for i in range(num_rows):
        product = random.choice(products)
        customer_id = f"CUST_{random.randint(1, 5000):06d}"
        
        # Create seasonal patterns
        date = fake.date_between(start_date='-2y', end_date='today')
        month = date.month
        
        # Seasonal pricing adjustments
        seasonal_multiplier = 1.0
        if month in [11, 12]:  # Holiday season
            seasonal_multiplier = random.uniform(1.1, 1.3)
        elif month in [6, 7, 8]:  # Summer
            seasonal_multiplier = random.uniform(0.9, 1.1)
        
        quantity = random.choices([1, 2, 3, 4, 5, 10], weights=[40, 25, 15, 10, 7, 3])[0]
        unit_price = round(product['base_price'] * seasonal_multiplier, 2)
        total_amount = round(unit_price * quantity, 2)
        
        # Add some data quality issues
        if random.random() < 0.05:  # 5% missing values
            customer_id = None
        if random.random() < 0.02:  # 2% invalid amounts
            total_amount = -total_amount
        
        sale = {
            'sale_id': f"SALE_{i+1:08d}",
            'customer_id': customer_id,
            'product_id': product['id'],
            'product_name': product['name'],
            'category': product['category'],
            'quantity': quantity,
            'unit_price': unit_price,
            'total_amount': total_amount,
            'sale_date': date,
            'sale_time': fake.time(),
            'payment_method': random.choices(['Credit Card', 'Debit Card', 'PayPal', 'Cash', 'Bank Transfer'], 
                                           weights=[40, 25, 20, 10, 5])[0],
            'discount_percent': round(random.uniform(0, 30), 2) if random.random() < 0.3 else 0,
            'sales_rep': fake.name(),
            'store_location': fake.city(),
            'region': random.choices(['North', 'South', 'East', 'West', 'Central'], 
                                   weights=[20, 20, 20, 20, 20])[0],
            'is_return': random.random() < 0.05,  # 5% returns
            'notes': fake.text(max_nb_chars=50) if random.random() < 0.1 else None
        }
        data.append(sale)
    
    return pd.DataFrame(data)

def generate_inventory_data(num_rows=3000):
    """Generate inventory data with stock levels and movements."""
    print(f"Generating {num_rows} inventory records...")
    
    # Create warehouse locations
    warehouses = [f"WH_{i+1:03d}" for i in range(20)]
    
    data = []
    for i in range(num_rows):
        # Create some products with different patterns
        is_slow_moving = random.random() < 0.2  # 20% slow moving
        is_fast_moving = random.random() < 0.3  # 30% fast moving
        
        if is_slow_moving:
            current_stock = random.randint(0, 50)
            reorder_level = random.randint(10, 30)
        elif is_fast_moving:
            current_stock = random.randint(100, 1000)
            reorder_level = random.randint(200, 500)
        else:
            current_stock = random.randint(20, 200)
            reorder_level = random.randint(50, 150)
        
        # Generate movement data
        movement_type = random.choices(['IN', 'OUT', 'ADJUSTMENT', 'TRANSFER'], 
                                     weights=[40, 40, 10, 10])[0]
        
        if movement_type == 'IN':
            quantity = random.randint(10, 100)
        elif movement_type == 'OUT':
            quantity = random.randint(1, 50)
        else:
            quantity = random.randint(-20, 20)
        
        inventory = {
            'item_id': f"ITEM_{i+1:06d}",
            'product_name': fake.catch_phrase(),
            'category': random.choices(['Electronics', 'Clothing', 'Books', 'Home', 'Sports', 'Beauty'], 
                                     weights=[25, 20, 15, 15, 15, 10])[0],
            'sku': f"SKU_{random.randint(100000, 999999)}",
            'warehouse': random.choice(warehouses),
            'current_stock': current_stock,
            'reorder_level': reorder_level,
            'max_stock': reorder_level * 3,
            'unit_cost': round(random.uniform(5, 500), 2),
            'selling_price': round(random.uniform(10, 1000), 2),
            'supplier': fake.company(),
            'last_restocked': fake.date_between(start_date='-1y', end_date='today'),
            'movement_type': movement_type,
            'movement_quantity': quantity,
            'movement_date': fake.date_between(start_date='-30d', end_date='today'),
            'is_active': random.random() < 0.95,  # 95% active items
            'location_zone': random.choice(['A', 'B', 'C', 'D']),
            'shelf_life_days': random.randint(30, 365) if random.random() < 0.3 else None,
            'notes': fake.text(max_nb_chars=80) if random.random() < 0.2 else None
        }
        data.append(inventory)
    
    return pd.DataFrame(data)

def generate_financial_data(num_rows=4000):
    """Generate financial data with transactions and accounts."""
    print(f"Generating {num_rows} financial records...")
    
    # Create account types
    account_types = ['Checking', 'Savings', 'Credit Card', 'Investment', 'Loan', 'Mortgage']
    
    data = []
    for i in range(num_rows):
        account_type = random.choice(account_types)
        
        # Create realistic transaction patterns
        if account_type == 'Credit Card':
            amount = round(random.uniform(-2000, 500), 2)
            transaction_type = random.choices(['Purchase', 'Payment', 'Interest', 'Fee'], 
                                            weights=[70, 20, 5, 5])[0]
        elif account_type == 'Savings':
            amount = round(random.uniform(0, 1000), 2)
            transaction_type = random.choices(['Deposit', 'Interest', 'Withdrawal'], 
                                            weights=[60, 30, 10])[0]
        else:
            amount = round(random.uniform(-1000, 2000), 2)
            transaction_type = random.choices(['Deposit', 'Withdrawal', 'Transfer', 'Fee'], 
                                            weights=[40, 30, 25, 5])[0]
        
        # Create some data quality issues
        if random.random() < 0.03:  # 3% missing amounts
            amount = None
        if random.random() < 0.01:  # 1% invalid dates
            transaction_date = fake.date_between(start_date='today', end_date='+30d')
        else:
            transaction_date = fake.date_between(start_date='-1y', end_date='today')
        
        financial = {
            'transaction_id': f"TXN_{i+1:08d}",
            'account_id': f"ACC_{random.randint(1, 1000):06d}",
            'account_type': account_type,
            'account_holder': fake.name(),
            'transaction_type': transaction_type,
            'amount': amount,
            'currency': random.choices(['USD', 'EUR', 'GBP', 'CAD'], weights=[70, 15, 10, 5])[0],
            'transaction_date': transaction_date,
            'posting_date': fake.date_between(start_date=transaction_date, end_date='today') if transaction_date <= datetime.now().date() else transaction_date,
            'description': fake.text(max_nb_chars=100),
            'merchant': fake.company() if transaction_type == 'Purchase' else None,
            'category': random.choices(['Food', 'Transportation', 'Entertainment', 'Utilities', 'Healthcare', 'Shopping'], 
                                     weights=[20, 15, 15, 15, 15, 20])[0],
            'balance_after': round(random.uniform(-5000, 50000), 2),
            'is_recurring': random.random() < 0.2,  # 20% recurring
            'reference_number': f"REF_{random.randint(100000, 999999)}",
            'status': random.choices(['Completed', 'Pending', 'Failed'], weights=[95, 4, 1])[0],
            'notes': fake.text(max_nb_chars=60) if random.random() < 0.15 else None
        }
        data.append(financial)
    
    return pd.DataFrame(data)

def generate_weather_data(num_rows=6000):
    """Generate weather data with seasonal patterns."""
    print(f"Generating {num_rows} weather records...")
    
    # Create weather stations
    stations = [f"WS_{i+1:03d}" for i in range(50)]
    
    data = []
    for i in range(num_rows):
        station = random.choice(stations)
        date = fake.date_between(start_date='-2y', end_date='today')
        month = date.month
        
        # Seasonal temperature patterns
        if month in [12, 1, 2]:  # Winter
            base_temp = random.uniform(-10, 15)
        elif month in [3, 4, 5]:  # Spring
            base_temp = random.uniform(5, 25)
        elif month in [6, 7, 8]:  # Summer
            base_temp = random.uniform(20, 35)
        else:  # Fall
            base_temp = random.uniform(10, 25)
        
        # Add some data quality issues
        if random.random() < 0.02:  # 2% extreme values
            base_temp = random.uniform(-50, 50)
        
        weather = {
            'station_id': station,
            'station_name': f"Weather Station {station}",
            'date': date,
            'temperature_c': round(base_temp, 1),
            'temperature_f': round(base_temp * 9/5 + 32, 1),
            'humidity_percent': random.randint(20, 100),
            'pressure_hpa': round(random.uniform(980, 1040), 1),
            'wind_speed_kmh': round(random.uniform(0, 50), 1),
            'wind_direction': random.choice(['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW']),
            'precipitation_mm': round(random.uniform(0, 50), 1) if random.random() < 0.3 else 0,
            'visibility_km': round(random.uniform(1, 20), 1),
            'uv_index': random.randint(0, 11),
            'weather_condition': random.choices(['Clear', 'Cloudy', 'Rainy', 'Snowy', 'Foggy', 'Stormy'], 
                                              weights=[30, 25, 20, 10, 10, 5])[0],
            'sunrise_time': fake.time(),
            'sunset_time': fake.time(),
            'recorded_at': fake.date_time_between(start_date=date, end_date=date + timedelta(days=1)),
            'data_quality': random.choices(['Good', 'Fair', 'Poor'], weights=[85, 12, 3])[0],
            'notes': fake.text(max_nb_chars=50) if random.random() < 0.1 else None
        }
        data.append(weather)
    
    return pd.DataFrame(data)

def generate_employee_data(num_rows=2000):
    """Generate employee data with HR information."""
    print(f"Generating {num_rows} employee records...")
    
    departments = ['Engineering', 'Sales', 'Marketing', 'HR', 'Finance', 'Operations', 'Customer Service']
    positions = ['Manager', 'Senior', 'Mid-level', 'Junior', 'Intern']
    
    data = []
    for i in range(num_rows):
        department = random.choice(departments)
        position = random.choice(positions)
        
        # Create realistic salary ranges by department and position
        salary_ranges = {
            'Engineering': {'Manager': (80000, 150000), 'Senior': (70000, 120000), 'Mid-level': (50000, 90000), 'Junior': (35000, 60000), 'Intern': (20000, 35000)},
            'Sales': {'Manager': (60000, 120000), 'Senior': (50000, 100000), 'Mid-level': (40000, 80000), 'Junior': (30000, 50000), 'Intern': (20000, 30000)},
            'Marketing': {'Manager': (55000, 110000), 'Senior': (45000, 90000), 'Mid-level': (35000, 70000), 'Junior': (25000, 45000), 'Intern': (20000, 30000)},
            'HR': {'Manager': (50000, 100000), 'Senior': (40000, 80000), 'Mid-level': (30000, 60000), 'Junior': (25000, 40000), 'Intern': (20000, 30000)},
            'Finance': {'Manager': (60000, 130000), 'Senior': (50000, 100000), 'Mid-level': (40000, 80000), 'Junior': (30000, 50000), 'Intern': (20000, 35000)},
            'Operations': {'Manager': (50000, 100000), 'Senior': (40000, 80000), 'Mid-level': (30000, 60000), 'Junior': (25000, 40000), 'Intern': (20000, 30000)},
            'Customer Service': {'Manager': (45000, 80000), 'Senior': (35000, 60000), 'Mid-level': (28000, 50000), 'Junior': (22000, 35000), 'Intern': (20000, 28000)}
        }
        
        min_salary, max_salary = salary_ranges[department][position]
        salary = random.randint(min_salary, max_salary)
        
        # Create some data quality issues
        if random.random() < 0.01:  # 1% missing salary
            salary = None
        
        employee = {
            'employee_id': f"EMP_{i+1:06d}",
            'first_name': fake.first_name(),
            'last_name': fake.last_name(),
            'email': fake.email(),
            'phone': fake.phone_number(),
            'department': department,
            'position': position,
            'manager_id': f"EMP_{random.randint(1, 200):06d}" if random.random() < 0.8 else None,
            'hire_date': fake.date_between(start_date='-10y', end_date='today'),
            'salary': salary,
            'bonus': round(random.uniform(0, 10000), 2) if random.random() < 0.3 else 0,
            'location': fake.city(),
            'work_remote': random.random() < 0.3,  # 30% remote workers
            'performance_rating': random.choices([1, 2, 3, 4, 5], weights=[5, 15, 40, 30, 10])[0],
            'years_experience': random.randint(0, 20),
            'education_level': random.choices(['High School', 'Bachelor', 'Master', 'PhD'], 
                                            weights=[20, 50, 25, 5])[0],
            'skills': ', '.join(random.sample(['Python', 'Java', 'SQL', 'Excel', 'Leadership', 'Communication', 'Analytics', 'Project Management'], 
                                            random.randint(2, 5))),
            'is_active': random.random() < 0.95,  # 95% active employees
            'last_review_date': fake.date_between(start_date='-1y', end_date='today'),
            'notes': fake.text(max_nb_chars=100) if random.random() < 0.2 else None
        }
        data.append(employee)
    
    return pd.DataFrame(data)

def generate_product_reviews(num_rows=7000):
    """Generate product review data with sentiment patterns."""
    print(f"Generating {num_rows} product review records...")
    
    # Create product categories with different sentiment patterns
    categories = {
        'Electronics': {'positive': 0.7, 'negative': 0.2, 'neutral': 0.1},
        'Clothing': {'positive': 0.6, 'negative': 0.25, 'neutral': 0.15},
        'Books': {'positive': 0.8, 'negative': 0.15, 'neutral': 0.05},
        'Home': {'positive': 0.65, 'negative': 0.2, 'neutral': 0.15},
        'Sports': {'positive': 0.75, 'negative': 0.2, 'neutral': 0.05},
        'Beauty': {'positive': 0.6, 'negative': 0.3, 'neutral': 0.1}
    }
    
    data = []
    for i in range(num_rows):
        category = random.choice(list(categories.keys()))
        sentiment_weights = categories[category]
        sentiment = random.choices(['positive', 'negative', 'neutral'], 
                                 weights=[sentiment_weights['positive'], sentiment_weights['negative'], sentiment_weights['neutral']])[0]
        
        # Generate rating based on sentiment
        if sentiment == 'positive':
            rating = random.choices([4, 5], weights=[30, 70])[0]
        elif sentiment == 'negative':
            rating = random.choices([1, 2], weights=[70, 30])[0]
        else:
            rating = 3
        
        # Create some data quality issues
        if random.random() < 0.02:  # 2% invalid ratings
            rating = random.randint(6, 10)
        
        review = {
            'review_id': f"REV_{i+1:08d}",
            'product_id': f"PROD_{random.randint(1, 1000):04d}",
            'product_name': fake.catch_phrase(),
            'category': category,
            'customer_id': f"CUST_{random.randint(1, 5000):06d}",
            'customer_name': fake.name(),
            'rating': rating,
            'title': fake.sentence(nb_words=6),
            'review_text': fake.text(max_nb_chars=500),
            'review_date': fake.date_between(start_date='-2y', end_date='today'),
            'verified_purchase': random.random() < 0.8,  # 80% verified purchases
            'helpful_votes': random.randint(0, 50),
            'total_votes': random.randint(0, 100),
            'sentiment': sentiment,
            'language': random.choices(['English', 'Spanish', 'French', 'German'], weights=[80, 10, 5, 5])[0],
            'is_anonymous': random.random() < 0.1,  # 10% anonymous
            'response_from_seller': fake.text(max_nb_chars=200) if random.random() < 0.2 else None,
            'response_date': fake.date_between(start_date='-1y', end_date='today') if random.random() < 0.2 else None,
            'tags': ', '.join(random.sample(['great', 'terrible', 'fast shipping', 'slow delivery', 'good quality', 'poor quality', 'recommended', 'not recommended'], 
                                          random.randint(1, 3))) if random.random() < 0.4 else None
        }
        data.append(review)
    
    return pd.DataFrame(data)

def generate_website_analytics(num_rows=9000):
    """Generate website analytics data with traffic patterns."""
    print(f"Generating {num_rows} website analytics records...")
    
    # Create page types with different traffic patterns
    page_types = {
        'Homepage': {'traffic': 0.3, 'bounce_rate': 0.4},
        'Product': {'traffic': 0.25, 'bounce_rate': 0.3},
        'Category': {'traffic': 0.2, 'bounce_rate': 0.35},
        'Blog': {'traffic': 0.15, 'bounce_rate': 0.5},
        'About': {'traffic': 0.05, 'bounce_rate': 0.6},
        'Contact': {'traffic': 0.05, 'bounce_rate': 0.7}
    }
    
    data = []
    for i in range(num_rows):
        page_type = random.choices(list(page_types.keys()), 
                                 weights=[page_types[p]['traffic'] for p in page_types.keys()])[0]
        
        # Generate traffic based on page type and time
        date = fake.date_between(start_date='-1y', end_date='today')
        month = date.month
        day_of_week = date.weekday()
        
        # Seasonal and weekly patterns
        base_traffic = random.randint(100, 10000)
        if month in [11, 12]:  # Holiday season
            base_traffic = int(base_traffic * random.uniform(1.2, 1.8))
        elif day_of_week in [5, 6]:  # Weekend
            base_traffic = int(base_traffic * random.uniform(0.7, 1.2))
        
        bounce_rate = page_types[page_type]['bounce_rate'] + random.uniform(-0.1, 0.1)
        bounce_rate = max(0, min(1, bounce_rate))  # Clamp between 0 and 1
        
        # Create some data quality issues
        if random.random() < 0.01:  # 1% negative traffic
            base_traffic = -base_traffic
        
        analytics = {
            'session_id': f"SESS_{i+1:08d}",
            'page_url': f"https://example.com/{fake.uri_path()}",
            'page_title': fake.sentence(nb_words=4),
            'page_type': page_type,
            'date': date,
            'hour': random.randint(0, 23),
            'visitor_id': f"VIS_{random.randint(1, 10000):06d}",
            'ip_address': fake.ipv4(),
            'user_agent': fake.user_agent(),
            'country': fake.country(),
            'city': fake.city(),
            'device_type': random.choices(['Desktop', 'Mobile', 'Tablet'], weights=[50, 40, 10])[0],
            'browser': random.choices(['Chrome', 'Firefox', 'Safari', 'Edge', 'Opera'], 
                                    weights=[60, 20, 10, 8, 2])[0],
            'traffic_source': random.choices(['Direct', 'Search', 'Social', 'Email', 'Referral'], 
                                           weights=[30, 35, 15, 10, 10])[0],
            'page_views': random.randint(1, 20),
            'session_duration': random.randint(10, 3600),  # seconds
            'bounce_rate': round(bounce_rate, 3),
            'conversion': random.random() < 0.05,  # 5% conversion rate
            'revenue': round(random.uniform(0, 500), 2) if random.random() < 0.05 else 0,
            'is_bot': random.random() < 0.1,  # 10% bot traffic
            'referrer': fake.url() if random.random() < 0.3 else None,
            'campaign_id': f"CAMP_{random.randint(1, 100):03d}" if random.random() < 0.2 else None,
            'keywords': ', '.join(fake.words(nb=3)) if random.random() < 0.3 else None
        }
        data.append(analytics)
    
    return pd.DataFrame(data)

def main():
    """Generate all test data files."""
    print("🚀 Generating Large Test Data for ETL Pipeline")
    print("=" * 60)
    
    # Create output directory
    output_dir = Path("raw_csv")
    output_dir.mkdir(exist_ok=True)
    
    # Define data generators with row counts
    generators = [
        ("customer_data.csv", generate_customer_data, 5000),
        ("sales_data.csv", generate_sales_data, 8000),
        ("inventory_data.csv", generate_inventory_data, 3000),
        ("financial_data.csv", generate_financial_data, 4000),
        ("weather_data.csv", generate_weather_data, 6000),
        ("employee_data.csv", generate_employee_data, 2000),
        ("product_reviews.csv", generate_product_reviews, 7000),
        ("website_analytics.csv", generate_website_analytics, 9000)
    ]
    
    total_rows = 0
    generated_files = []
    
    for filename, generator_func, num_rows in generators:
        print(f"\n📊 Generating {filename}...")
        
        try:
            # Generate data
            df = generator_func(num_rows)
            
            # Save to CSV
            filepath = output_dir / filename
            df.to_csv(filepath, index=False)
            
            # Get file size
            file_size = filepath.stat().st_size
            file_size_mb = file_size / (1024 * 1024)
            
            print(f"✅ Generated {filename}")
            print(f"   Rows: {len(df):,}")
            print(f"   Columns: {len(df.columns)}")
            print(f"   File size: {file_size_mb:.2f} MB")
            
            total_rows += len(df)
            generated_files.append({
                'filename': filename,
                'rows': len(df),
                'columns': len(df.columns),
                'size_mb': file_size_mb
            })
            
        except Exception as e:
            print(f"❌ Error generating {filename}: {e}")
    
    # Generate summary report
    print(f"\n📋 Generation Summary")
    print("=" * 60)
    print(f"Total files generated: {len(generated_files)}")
    print(f"Total rows generated: {total_rows:,}")
    print(f"Total file size: {sum(f['size_mb'] for f in generated_files):.2f} MB")
    
    print(f"\n📁 Generated Files:")
    for file_info in generated_files:
        print(f"  • {file_info['filename']}: {file_info['rows']:,} rows, {file_info['columns']} columns, {file_info['size_mb']:.2f} MB")
    
    # Save generation report
    report = {
        'generation_date': datetime.now().isoformat(),
        'total_files': len(generated_files),
        'total_rows': total_rows,
        'total_size_mb': sum(f['size_mb'] for f in generated_files),
        'files': generated_files
    }
    
    report_file = output_dir / "generation_report.json"
    with open(report_file, 'w') as f:
        json.dump(report, f, indent=2)
    
    print(f"\n📄 Generation report saved to: {report_file}")
    print(f"\n🎉 Large test data generation completed!")
    print(f"   Files are ready for ETL pipeline testing with realistic data volumes.")

if __name__ == "__main__":
    main()
