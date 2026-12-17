# MOVIE MAGIC — Smart Movie Ticket Booking System

> **Your Movie. Your Seats. Your Experience.**

---

## 1. Project Introduction

**Movie Magic** is a complete, responsive, cloud-ready movie ticket booking web application built with **Python Flask**, **HTML5**, **Internal CSS3**, and **SQLite**—with zero JavaScript on the frontend and a strict, clean three-source-file application architecture (`app.py`, `templates/index.html`, and `templates/pages.html`).

The system works locally right out of the box without requiring an AWS account, while preparing modular `Boto3` services inside `app.py` for seamless future deployment on **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM**, and **Amazon EC2**.

---

## 2. Problem Statement

Traditional cinema ticket counters and basic web prototypes suffer from:
- Long physical queues and lack of multi-city showtime visibility.
- Insecure booking flows that trust client-submitted prices or fail to lock seats atomically, leading to double bookings.
- Complex multi-file frontends relying heavily on client-side scripts instead of clean, accessible server-rendered forms.

---

## 3. Objectives

1. Provide secure user registration and login with password hashing, HTTP-only Flask sessions, and CSRF protection.
2. Enable fast movie search and filtering by title, genre, language, and city using standard HTML `GET` forms.
3. Deliver a realistic cinema seat selection map using pure HTML checkboxes and CSS styling (green available, blue executive, purple premium, red selected, grey booked).
4. Prevent double bookings using atomic database transactions and server-side price calculations.
5. Maintain a modular AWS integration layer (`DynamoDBService` and `send_sns_notification`) ready for cloud migration without hardcoded credentials.

---

## 4. Technology Stack

| Layer | Technology |
| :--- | :--- |
| **Frontend** | HTML5, Internal CSS3 (`<style>`), CSS Grid & Flexbox, Media Queries (Zero JavaScript) |
| **Backend** | Python 3, Flask, Werkzeug Password Hashing, Flask Sessions, CSRF Token Validation |
| **Local Database** | SQLite 3 (auto-initialized in `instance/moviemagic.db`) |
| **Cloud SDK** | Boto3 (AWS SDK for Python) |
| **Future AWS Stack** | Amazon DynamoDB, Amazon SNS, AWS IAM (EC2 Instance Role), Amazon EC2, Gunicorn, Nginx |

---

## 5. Folder Structure

```text
Movie Magic/
├── app.py                  # Complete Flask backend, SQLite layer, and AWS integration classes
├── requirements.txt        # Python dependencies
├── README.md               # Complete documentation & setup guide
├── .env.example            # Sample environment configuration
├── .gitignore              # Git ignore rules (excludes .env and instance/)
├── templates/
│   ├── index.html          # Homepage (Hero, Search/Filters, Trending, Now Showing, Coming Soon, About, Contact)
│   └── pages.html          # Reusable multi-section template (Register, Login, Movies, Details, Seats, Confirmation, Bookings, About, Contact)
└── instance/
    └── moviemagic.db       # Auto-generated SQLite database on first startup
```

---

## 6. Application Workflow

1. **Explore & Search (`/`, `/movies`)**: Users browse Trending, Now Showing, Featured, and Coming Soon sections or filter by keyword, city, genre, and language via `GET` forms.
2. **Movie Details & Showtimes (`/movie/<movie_id>`)**: Users view synopsis, cast, rating, and select a city/date to view available theatres and showtimes.
3. **Authentication (`/register`, `/login`)**: Protected booking routes redirect unauthenticated users to `/login` (with `next` return path) and return them directly to seat selection after sign-in.
4. **Pure HTML/CSS Seat Selection (`/seats/<show_id>`)**: Users click seat checkboxes arranged across Standard, Executive, and Premium VIP tiers and submit the `POST` form.
5. **Atomic Booking & Confirmation (`/book/<show_id>` -> `/confirmation/<booking_id>`)**:
   - Backend validates CSRF token, seat ownership, and seat availability inside a SQLite `BEGIN IMMEDIATE` transaction.
   - Ticket subtotal and convenience fee (`₹25/ticket`) are computed strictly on the server.
   - Unique Booking ID (`MM-YYYYMMDD-XXXXXX`) is generated, seats are marked `booked`, and notification dispatch runs.
6. **Booking History (`/my-bookings`)**: Users view only their own confirmed bookings and open any printable e-ticket.

---

## 7. Database Design

### A. Local SQLite Schema (`instance/moviemagic.db`)
- **`Users`**: `user_id` (PK), `full_name`, `email` (Unique), `phone`, `password_hash`, `created_at`
- **`Movies`**: `movie_id` (PK), `title`, `description`, `genre`, `language`, `duration`, `rating`, `poster_url`, `release_date`, `status`, `cast_info`, `certificate`, `is_trending`, `is_popular`
- **`Theatres`**: `theatre_id` (PK), `theatre_name`, `location`, `address`
- **`Shows`**: `show_id` (PK), `movie_id` (FK), `theatre_id` (FK), `show_date`, `show_time`, `ticket_price`, `total_seats`, `status`
- **`Seats`**: `seat_id` (PK), `show_id` (FK), `seat_number`, `seat_type`, `price`, `status` (`available` | `booked`)
- **`Bookings`**: `booking_id` (PK), `user_id` (FK), `show_id` (FK), `booking_date`, `total_tickets`, `total_amount`, `booking_status`
- **`Booking_Seats`**: `id` (PK), `booking_id` (FK), `seat_id` (FK)

### B. Future Amazon DynamoDB Design
| Table Name | Partition Key | Sort Key | Global Secondary Index (GSI) |
| :--- | :--- | :--- | :--- |
| `MovieMagic-Users` | `user_id` (S) | — | `EmailIndex` (PK: `email`) |
| `MovieMagic-Movies` | `movie_id` (S) | — | `GenreIndex` (PK: `genre`) |
| `MovieMagic-Theatres` | `theatre_id` (S) | — | — |
| `MovieMagic-Shows` | `show_id` (S) | — | `MovieDateIndex` (PK: `movie_id`, SK: `show_date`) |
| `MovieMagic-Seats` | `show_id` (S) | `seat_number` (S) | — |
| `MovieMagic-Bookings` | `booking_id` (S) | — | `UserBookingsIndex` (PK: `user_id`, SK: `booking_date`) |

`DynamoDBService.create_booking_atomic()` in `app.py` uses `transact_write_items` with `ConditionExpression="attribute_exists(seat_number) AND #st = :avail"` to prevent double booking.

---

## 8. Installation & Local Execution Instructions

1. **Create and activate a Python virtual environment (recommended):**
   ```bash
   python -m venv venv
   # Windows PowerShell:
   .\venv\Scripts\Activate.ps1
   # Linux / macOS:
   source venv/bin/activate
   ```

2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

3. **Run the application locally:**
   ```bash
   python app.py
   ```
   On first run, `app.py` automatically creates `instance/moviemagic.db` and seeds 10 movies, 6 theatres across 4 cities, upcoming shows, 96 seats per show, and a demo user account.

4. **Open in your browser:**
   Navigate to `http://127.0.0.1:5000`

### Demo User Credentials
- **Email:** `demo@moviemagic.com`
- **Password:** `DemoUser@123`

---

## 9. AWS Cloud Setup (DynamoDB, SNS, IAM)

### Step A: Amazon DynamoDB Setup
1. Open **AWS Console -> DynamoDB -> Create table** (On-demand capacity).
2. Create the 6 tables listed in Section 7B (`MovieMagic-Users`, `MovieMagic-Movies`, `MovieMagic-Theatres`, `MovieMagic-Shows`, `MovieMagic-Seats`, `MovieMagic-Bookings`).
3. Add the Global Secondary Indexes (`EmailIndex`, `GenreIndex`, `MovieDateIndex`, `UserBookingsIndex`).

### Step B: Amazon SNS Setup
1. Open **AWS Console -> Simple Notification Service (SNS) -> Topics -> Create topic**.
2. Choose **Standard**, name it `MovieMagic-BookingNotifications`, and copy its **Topic ARN**.
3. Create an **Email** subscription under the topic and **confirm the subscription** via the link sent to your email inbox.
4. Set `NOTIFICATION_BACKEND=sns` and `SNS_TOPIC_ARN=<your-topic-arn>` in `.env`.
   *(Note: `send_sns_notification()` catches AWS errors safely so unconfirmed SNS emails never fail a valid ticket booking.)*

### Step C: Least-Privilege IAM Role Setup
1. Open **AWS Console -> IAM -> Policies -> Create policy -> JSON**:
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "MovieMagicDynamoDB",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:Query",
        "dynamodb:Scan",
        "dynamodb:BatchWriteItem",
        "dynamodb:DescribeTable"
      ],
      "Resource": [
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/MovieMagic-*",
        "arn:aws:dynamodb:<REGION>:<ACCOUNT_ID>:table/MovieMagic-*/index/*"
      ]
    },
    {
      "Sid": "MovieMagicSNS",
      "Effect": "Allow",
      "Action": ["sns:Publish"],
      "Resource": "arn:aws:sns:<REGION>:<ACCOUNT_ID>:MovieMagic-BookingNotifications"
    }
  ]
}
```
2. Create an **IAM Role** for **AWS Service -> EC2**, attach the policy above, and name it `MovieMagicEC2Role`.
3. Attach `MovieMagicEC2Role` to your EC2 instance (never hardcode AWS access keys or secret keys).

---

## 10. Amazon EC2 Deployment (Gunicorn + Nginx)

1. **Launch EC2 Instance**: Ubuntu 24.04 LTS or Amazon Linux 2023 (`t2.micro`/`t3.micro`), attach `MovieMagicEC2Role`, and open Security Group ports **22** (My IP) and **80** (`0.0.0.0/0`).
2. **Install Python, Nginx, and dependencies**:
   ```bash
   sudo apt update && sudo apt install -y python3 python3-pip python3-venv nginx
   cd /var/www/moviemagic
   python3 -m venv venv && source venv/bin/activate
   pip install -r requirements.txt
   ```
3. **Create `.env`** from `.env.example` with a strong `SECRET_KEY`, `FLASK_ENV=production`, `AWS_REGION`, and `SNS_TOPIC_ARN`.
4. **Run Gunicorn via systemd** (`/etc/systemd/system/moviemagic.service`):
   ```ini
   [Unit]
   Description=Gunicorn for Movie Magic
   After=network.target

   [Service]
   User=ubuntu
   Group=www-data
   WorkingDirectory=/var/www/moviemagic
   EnvironmentFile=/var/www/moviemagic/.env
   ExecStart=/var/www/moviemagic/venv/bin/gunicorn --workers 3 --bind 127.0.0.1:8000 app:app
   Restart=always

   [Install]
   WantedBy=multi-user.target
   ```
5. **Configure Nginx Reverse Proxy** (`/etc/nginx/sites-available/moviemagic`):
   ```nginx
   server {
       listen 80;
       server_name _;
       location / {
           proxy_pass http://127.0.0.1:8000;
           proxy_set_header Host $host;
           proxy_set_header X-Real-IP $remote_addr;
           proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
       }
   }
   ```
   Enable the site, run `sudo nginx -t`, and `sudo systemctl restart nginx`.

---

## 11. Testing Instructions

Verify all end-to-end workflows after starting `python app.py`:
1. **Registration**: Visit `/register`, create a new account, and confirm duplicate email registration is rejected.
2. **Login**: Log in at `/login` (or test `demo@moviemagic.com` / `DemoUser@123`) and verify session persistence.
3. **Search & Filter**: Search `"Eclipse"` and filter by genre/city on `/` and `/movies`.
4. **Movie Details & Showtimes**: Open `/movie/1`, switch date/city filters, and click a showtime.
5. **Seat Selection & Booking**: Check green/blue/purple seat checkboxes on `/seats/<show_id>` and submit **Confirm & Book Seats**.
6. **Confirmation & Seat Locking**: Verify Booking ID on `/confirmation/<booking_id>`, navigate back to `/seats/<show_id>`, and confirm booked seats are grey/disabled.
7. **Double-Booking & Ownership Isolation**: Verify resubmitting the same `seat_id` returns HTTP 409 and another user cannot view `/confirmation/<booking_id>` (returns 404).
8. **Booking History**: Visit `/my-bookings` to confirm only the logged-in user's tickets appear.

---

## 12. Conclusion

Movie Magic demonstrates how a clean, zero-JavaScript, three-source-file Flask application can deliver a complete cinema booking experience locally with SQLite while adhering to production security and AWS cloud architecture best practices.
