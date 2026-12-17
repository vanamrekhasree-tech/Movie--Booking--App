"""MOVIE MAGIC — Smart Movie Ticket Booking System.

Single-file Flask backend application containing:
  - Environment-based configuration
  - SQLite schema initialization, sample seeding, and atomic transactions
  - Modular AWS DynamoDB & Amazon SNS integration classes/functions (boto3 + IAM role)
  - Secure authentication, CSRF protection, and input validation
  - All application routes rendering strictly 'index.html' and 'pages.html'
"""

from __future__ import annotations

import hmac
import html
import logging
import os
import re
import secrets
import sqlite3
import uuid
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from typing import Any, Callable, Dict, List, Optional
from urllib.parse import urlparse

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
from flask import (
    Flask,
    Response,
    abort,
    flash,
    g,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# ----------------------------------------------------------------------
# Configuration & Logging
# ----------------------------------------------------------------------
BASE_DIR = os.path.abspath(os.path.dirname(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("moviemagic")

EMAIL_REGEX = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")
PHONE_REGEX = re.compile(r"^[+\d][\d\s\-()]{7,18}$")


class Config:
    """Application configuration loaded from environment variables."""

    FLASK_ENV = os.environ.get("FLASK_ENV", "development")
    DEBUG = FLASK_ENV == "development"
    SECRET_KEY = os.environ.get(
        "SECRET_KEY",
        "moviemagic-dev-secret-change-in-production-9f4c2b8e",
    )

    SESSION_COOKIE_HTTPONLY = True
    SESSION_COOKIE_SAMESITE = "Lax"
    SESSION_COOKIE_SECURE = os.environ.get("SESSION_COOKIE_SECURE", "false").lower() == "true"
    PERMANENT_SESSION_LIFETIME = timedelta(days=7)

    APP_HOST = os.environ.get("APP_HOST", "127.0.0.1")
    APP_PORT = int(os.environ.get("APP_PORT", "5000"))

    DB_BACKEND = os.environ.get("DB_BACKEND", "sqlite").lower()
    NOTIFICATION_BACKEND = os.environ.get("NOTIFICATION_BACKEND", "local").lower()

    INSTANCE_DIR = os.path.join(BASE_DIR, "instance")
    _raw_db_path = os.environ.get("SQLITE_DB_PATH", os.path.join(INSTANCE_DIR, "moviemagic.db"))
    SQLITE_DB_PATH = _raw_db_path if os.path.isabs(_raw_db_path) else os.path.join(BASE_DIR, _raw_db_path)

    AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1")
    SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")

    DDB_USERS_TABLE = os.environ.get("DDB_USERS_TABLE", "MovieMagic-Users")
    DDB_MOVIES_TABLE = os.environ.get("DDB_MOVIES_TABLE", "MovieMagic-Movies")
    DDB_THEATRES_TABLE = os.environ.get("DDB_THEATRES_TABLE", "MovieMagic-Theatres")
    DDB_SHOWS_TABLE = os.environ.get("DDB_SHOWS_TABLE", "MovieMagic-Shows")
    DDB_SEATS_TABLE = os.environ.get("DDB_SEATS_TABLE", "MovieMagic-Seats")
    DDB_BOOKINGS_TABLE = os.environ.get("DDB_BOOKINGS_TABLE", "MovieMagic-Bookings")

    CONVENIENCE_FEE_PER_TICKET = 25.00
    MAX_SEATS_PER_BOOKING = 10
    CURRENCY_SYMBOL = "₹"


# ----------------------------------------------------------------------
# Domain Exceptions
# ----------------------------------------------------------------------
class DuplicateEmailError(Exception):
    """Raised when registering with an existing email address."""


class SeatConflictError(Exception):
    """Raised when one or more selected seats are already booked."""


class BookingValidationError(Exception):
    """Raised when seat or show validation fails."""


# ----------------------------------------------------------------------
# Future AWS Cloud Integration Layer (DynamoDB + SNS via IAM Role)
# ----------------------------------------------------------------------
class DynamoDBService:
    """Modular Amazon DynamoDB repository for future AWS migration.

    Uses boto3 without hardcoded credentials (relies on EC2 IAM Instance Role).
    Table & GSI design:
      - MovieMagic-Users (PK: user_id) | GSI: EmailIndex (PK: email)
      - MovieMagic-Movies (PK: movie_id) | GSI: GenreIndex (PK: genre)
      - MovieMagic-Theatres (PK: theatre_id)
      - MovieMagic-Shows (PK: show_id) | GSI: MovieDateIndex (PK: movie_id, SK: show_date)
      - MovieMagic-Seats (PK: show_id, SK: seat_number)
      - MovieMagic-Bookings (PK: booking_id) | GSI: UserBookingsIndex (PK: user_id, SK: booking_date)
    """

    def __init__(self, region_name: Optional[str] = None) -> None:
        self.region_name = region_name or Config.AWS_REGION
        self.users_table = Config.DDB_USERS_TABLE
        self.movies_table = Config.DDB_MOVIES_TABLE
        self.theatres_table = Config.DDB_THEATRES_TABLE
        self.shows_table = Config.DDB_SHOWS_TABLE
        self.seats_table = Config.DDB_SEATS_TABLE
        self.bookings_table = Config.DDB_BOOKINGS_TABLE
        self._resource = None
        self._client = None

    @property
    def resource(self):
        if self._resource is None:
            self._resource = boto3.resource("dynamodb", region_name=self.region_name)
        return self._resource

    @property
    def client(self):
        if self._client is None:
            self._client = boto3.client("dynamodb", region_name=self.region_name)
        return self._client

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        table = self.resource.Table(self.users_table)
        resp = table.query(
            IndexName="EmailIndex",
            KeyConditionExpression=Key("email").eq(email.strip().lower()),
            Limit=1,
        )
        items = resp.get("Items", [])
        return items[0] if items else None

    def get_movies_by_genre(self, genre: str) -> List[Dict[str, Any]]:
        table = self.resource.Table(self.movies_table)
        resp = table.query(
            IndexName="GenreIndex",
            KeyConditionExpression=Key("genre").eq(genre),
        )
        return resp.get("Items", [])

    def get_shows_by_movie_date(self, movie_id: str, show_date: str) -> List[Dict[str, Any]]:
        table = self.resource.Table(self.shows_table)
        resp = table.query(
            IndexName="MovieDateIndex",
            KeyConditionExpression=Key("movie_id").eq(str(movie_id)) & Key("show_date").eq(show_date),
        )
        return resp.get("Items", [])

    def get_user_bookings(self, user_id: str) -> List[Dict[str, Any]]:
        table = self.resource.Table(self.bookings_table)
        resp = table.query(
            IndexName="UserBookingsIndex",
            KeyConditionExpression=Key("user_id").eq(str(user_id)),
            ScanIndexForward=False,
        )
        return resp.get("Items", [])

    def create_booking_atomic(
        self,
        user_id: str,
        show_id: str,
        seat_numbers: List[str],
        convenience_fee_per_ticket: float = 25.0,
    ) -> Dict[str, Any]:
        """Atomically reserve seats and store booking using DynamoDB TransactWriteItems."""
        seats_tbl = self.resource.Table(self.seats_table)
        selected_seats: List[Dict[str, Any]] = []

        for seat_num in seat_numbers:
            resp = seats_tbl.get_item(Key={"show_id": str(show_id), "seat_number": seat_num})
            seat = resp.get("Item")
            if not seat or seat.get("status") != "available":
                raise SeatConflictError(f"Seat {seat_num} is no longer available.")
            selected_seats.append(seat)

        subtotal = sum(float(s["price"]) for s in selected_seats)
        total_amount = round(subtotal + convenience_fee_per_ticket * len(selected_seats), 2)
        booking_id = f"MM-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{uuid.uuid4().hex[:6].upper()}"
        booking_date = datetime.now(timezone.utc).isoformat()

        transact_items: List[Dict[str, Any]] = [
            {
                "Update": {
                    "TableName": self.seats_table,
                    "Key": {
                        "show_id": {"S": str(show_id)},
                        "seat_number": {"S": str(seat["seat_number"])},
                    },
                    "UpdateExpression": "SET #st = :booked, booking_id = :bid",
                    "ConditionExpression": "attribute_exists(seat_number) AND #st = :avail",
                    "ExpressionAttributeNames": {"#st": "status"},
                    "ExpressionAttributeValues": {
                        ":booked": {"S": "booked"},
                        ":avail": {"S": "available"},
                        ":bid": {"S": booking_id},
                    },
                }
            }
            for seat in selected_seats
        ]
        transact_items.append(
            {
                "Put": {
                    "TableName": self.bookings_table,
                    "Item": {
                        "booking_id": {"S": booking_id},
                        "user_id": {"S": str(user_id)},
                        "show_id": {"S": str(show_id)},
                        "booking_date": {"S": booking_date},
                        "total_tickets": {"N": str(len(selected_seats))},
                        "total_amount": {"N": str(Decimal(str(total_amount)))},
                        "booking_status": {"S": "Confirmed"},
                    },
                    "ConditionExpression": "attribute_not_exists(booking_id)",
                }
            }
        )

        try:
            self.client.transact_write_items(TransactItems=transact_items)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "TransactionCanceledException":
                raise SeatConflictError("Selected seats were just booked by another user.") from exc
            raise

        return {
            "booking_id": booking_id,
            "total_amount": total_amount,
            "total_tickets": len(selected_seats),
            "booking_date": booking_date,
        }


def send_sns_notification(
    booking_details: Dict[str, Any],
    backend: str = "local",
    aws_region: str = "ap-south-1",
    sns_topic_arn: str = "",
) -> Dict[str, Any]:
    """Send booking confirmation via local simulation or Amazon SNS.

    SNS delivery errors are caught and logged so a confirmed booking is never
    erroneously rolled back or marked failed (e.g., pending email confirmation).
    """
    booking_id = booking_details.get("booking_id", "")
    customer_name = booking_details.get("customer_name", "Guest")
    customer_email = booking_details.get("customer_email", "")
    movie_title = booking_details.get("movie_title", "")
    theatre_name = booking_details.get("theatre_name", "")
    location = booking_details.get("location", "")
    show_date = booking_details.get("show_date", "")
    show_time = booking_details.get("show_time", "")
    seats = ", ".join(booking_details.get("seats", []))
    total_amount = float(booking_details.get("total_amount", 0.0))
    currency = booking_details.get("currency", "₹")

    subject = f"Movie Magic Ticket Confirmed — {movie_title} ({booking_id})"
    message = (
        f"Hello {customer_name},\n\n"
        f"Your Movie Magic ticket booking is confirmed!\n\n"
        f"Booking ID  : {booking_id}\n"
        f"Movie       : {movie_title}\n"
        f"Theatre     : {theatre_name} ({location})\n"
        f"Show Date   : {show_date}\n"
        f"Show Time   : {show_time}\n"
        f"Seats       : {seats}\n"
        f"Total Paid  : {currency}{total_amount:.2f}\n\n"
        f"Your Movie. Your Seats. Your Experience."
    )
    sent_at = datetime.now(timezone.utc).isoformat()

    if backend == "sns" and sns_topic_arn:
        try:
            sns_client = boto3.client("sns", region_name=aws_region)
            resp = sns_client.publish(
                TopicArn=sns_topic_arn,
                Subject=subject[:100],
                Message=message,
            )
            return {
                "channel": "aws-sns",
                "status": "sent",
                "recipient": customer_email,
                "subject": subject,
                "message_preview": message,
                "message_id": resp.get("MessageId"),
                "sent_at": sent_at,
            }
        except (ClientError, BotoCoreError) as exc:
            logger.error("Amazon SNS notification failed (booking stays confirmed): %s", exc)
            return {
                "channel": "aws-sns",
                "status": "delivery_deferred",
                "recipient": customer_email,
                "subject": subject,
                "message_preview": message,
                "message_id": None,
                "sent_at": sent_at,
            }

    logger.info("[LOCAL NOTIFICATION] To=%s | Subject=%s", customer_email, subject)
    return {
        "channel": "local-simulated",
        "status": "sent",
        "recipient": customer_email,
        "subject": subject,
        "message_preview": message,
        "message_id": f"local-{booking_id}",
        "sent_at": sent_at,
    }


# ----------------------------------------------------------------------
# SQLite Local Database Layer
# ----------------------------------------------------------------------
def get_db_connection(db_path: str) -> sqlite3.Connection:
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=15.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_db(db_path: str) -> None:
    """Create SQLite tables and populate initial sample movies, theatres, shows, and seats."""
    conn = get_db_connection(db_path)
    try:
        with conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS Users (
                    user_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    full_name TEXT NOT NULL,
                    email TEXT NOT NULL UNIQUE,
                    phone TEXT NOT NULL,
                    password_hash TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS Movies (
                    movie_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    title TEXT NOT NULL,
                    description TEXT NOT NULL,
                    genre TEXT NOT NULL,
                    language TEXT NOT NULL,
                    duration TEXT NOT NULL,
                    rating REAL NOT NULL,
                    poster_url TEXT NOT NULL,
                    release_date TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'now_showing',
                    cast_info TEXT NOT NULL DEFAULT '',
                    certificate TEXT NOT NULL DEFAULT 'UA',
                    is_trending INTEGER NOT NULL DEFAULT 0,
                    is_popular INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS Theatres (
                    theatre_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    theatre_name TEXT NOT NULL,
                    location TEXT NOT NULL,
                    address TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS Shows (
                    show_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    movie_id INTEGER NOT NULL,
                    theatre_id INTEGER NOT NULL,
                    show_date TEXT NOT NULL,
                    show_time TEXT NOT NULL,
                    ticket_price REAL NOT NULL,
                    total_seats INTEGER NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active',
                    FOREIGN KEY (movie_id) REFERENCES Movies(movie_id) ON DELETE CASCADE,
                    FOREIGN KEY (theatre_id) REFERENCES Theatres(theatre_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS Seats (
                    seat_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    show_id INTEGER NOT NULL,
                    seat_number TEXT NOT NULL,
                    seat_type TEXT NOT NULL,
                    price REAL NOT NULL,
                    status TEXT NOT NULL DEFAULT 'available',
                    FOREIGN KEY (show_id) REFERENCES Shows(show_id) ON DELETE CASCADE,
                    UNIQUE (show_id, seat_number)
                );

                CREATE TABLE IF NOT EXISTS Bookings (
                    booking_id TEXT PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    show_id INTEGER NOT NULL,
                    booking_date TEXT NOT NULL,
                    total_tickets INTEGER NOT NULL,
                    total_amount REAL NOT NULL,
                    booking_status TEXT NOT NULL DEFAULT 'Confirmed',
                    FOREIGN KEY (user_id) REFERENCES Users(user_id),
                    FOREIGN KEY (show_id) REFERENCES Shows(show_id)
                );

                CREATE TABLE IF NOT EXISTS Booking_Seats (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    booking_id TEXT NOT NULL,
                    seat_id INTEGER NOT NULL,
                    FOREIGN KEY (booking_id) REFERENCES Bookings(booking_id) ON DELETE CASCADE,
                    FOREIGN KEY (seat_id) REFERENCES Seats(seat_id),
                    UNIQUE (booking_id, seat_id)
                );

                CREATE TABLE IF NOT EXISTS Notification_Logs (
                    log_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    booking_id TEXT NOT NULL,
                    channel TEXT NOT NULL,
                    recipient TEXT NOT NULL,
                    subject TEXT NOT NULL,
                    message_preview TEXT NOT NULL,
                    delivery_status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS Contact_Messages (
                    message_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    email TEXT NOT NULL,
                    subject TEXT NOT NULL,
                    message TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_shows_movie_date ON Shows(movie_id, show_date);
                CREATE INDEX IF NOT EXISTS idx_seats_show ON Seats(show_id, status);
                CREATE INDEX IF NOT EXISTS idx_bookings_user ON Bookings(user_id, booking_date);
                """
            )

        if conn.execute("SELECT COUNT(*) AS cnt FROM Movies").fetchone()["cnt"] == 0:
            _seed_sample_data(conn)
    finally:
        conn.close()


def _seed_sample_data(conn: sqlite3.Connection) -> None:
    """Insert initial demo account, movies, theatres, shows, seats, and sample booking."""
    today = date.today()
    now_iso = datetime.now(timezone.utc).isoformat()

    with conn:
        conn.execute(
            """
            INSERT INTO Users (full_name, email, phone, password_hash, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                "Aarav Sharma",
                "demo@moviemagic.com",
                "+91 9876543210",
                generate_password_hash("DemoUser@123"),
                now_iso,
            ),
        )
        demo_user_id = conn.execute(
            "SELECT user_id FROM Users WHERE email = ?", ("demo@moviemagic.com",)
        ).fetchone()["user_id"]

        movies = [
            (
                "Eclipse Horizon",
                "When a rogue gravitational anomaly threatens Earth's orbital stations, a disgraced astrophysicist and a salvage crew must cross an unstable wormhole before the final solar eclipse locks them out forever.",
                "Sci-Fi",
                "English",
                "2h 28m",
                9.1,
                "/poster/1",
                (today - timedelta(days=4)).isoformat(),
                "now_showing",
                "Ryan Vance, Elena Rostova, Marcus Chen, Priya Kapoor",
                "UA",
                1,
                1,
            ),
            (
                "Crimson Syndicate",
                "An undercover cyber-intelligence officer infiltrates Mumbai's high-stakes financial underworld, uncovering a conspiracy linking shadow auctions to an international vault heist.",
                "Thriller",
                "Hindi",
                "2h 18m",
                8.8,
                "/poster/2",
                (today - timedelta(days=8)).isoformat(),
                "now_showing",
                "Vikram Aditya, Tara Deshmukh, Kabir Malhotra, Zoya Khan",
                "UA",
                1,
                1,
            ),
            (
                "Monsoon Letters",
                "Two strangers exchanging misdelivered postcards across coastal Konkan railways discover their lives have been intertwined across three unforgettable monsoon seasons.",
                "Romance",
                "Hindi",
                "2h 05m",
                8.6,
                "/poster/3",
                (today - timedelta(days=11)).isoformat(),
                "now_showing",
                "Rohan Mehra, Ananya Nair, Siddharth Roy",
                "U",
                0,
                1,
            ),
            (
                "Neon Samurai: Zero",
                "In the rain-slicked megacity of Neo-Kyoto 2094, a lone blade-runner protects an AI archivist carrying the last unencrypted memories of humanity.",
                "Action",
                "English",
                "2h 15m",
                9.0,
                "/poster/4",
                (today - timedelta(days=3)).isoformat(),
                "now_showing",
                "Kenji Sato, Maya Lin, Devon Brooks",
                "UA",
                1,
                0,
            ),
            (
                "Vortex Protocol",
                "A special operations tactician races across Hyderabad and Vienna in a 48-hour blackout to disarm a rogue satellite network before midnight.",
                "Action",
                "Telugu",
                "2h 32m",
                8.9,
                "/poster/5",
                (today - timedelta(days=6)).isoformat(),
                "now_showing",
                "Arjun Varma, Keerthi Reddy, Prakash Rao, Neha Shetty",
                "UA",
                1,
                1,
            ),
            (
                "The Last Encore",
                "After losing her hearing at the peak of her concert career, a celebrated violinist teams up with a street percussionist to stage one final symphony.",
                "Drama",
                "English",
                "1h 58m",
                8.4,
                "/poster/6",
                (today - timedelta(days=14)).isoformat(),
                "now_showing",
                "Clara Bennett, Julian Alvarez, Nora Evans",
                "U",
                0,
                0,
            ),
            (
                "Midnight Manor",
                "A heritage restoration architect spends seven nights cataloging an abandoned colonial estate in Ooty—only to realize the blueprint changes after midnight.",
                "Horror",
                "Tamil",
                "2h 08m",
                8.2,
                "/poster/7",
                (today - timedelta(days=5)).isoformat(),
                "now_showing",
                "Karthik Subramanian, Divya Krishnan, Arvind Swamy",
                "A",
                0,
                0,
            ),
            (
                "Double Trouble Express",
                "Two identical wedding planners accidentally swap briefcases—and VIP clients—aboard an overnight luxury train from Delhi to Udaipur.",
                "Comedy",
                "Hindi",
                "2h 02m",
                8.0,
                "/poster/8",
                (today - timedelta(days=9)).isoformat(),
                "now_showing",
                "Varun Kapoor, Kriti Verma, Paresh Joshi, Mona Singh",
                "U",
                0,
                1,
            ),
            (
                "Aetherium: Crown of Stars",
                "An exiled cartographer discovers a celestial compass leading to floating sky-citadels above an ancient storm-locked ocean.",
                "Fantasy",
                "English",
                "2h 40m",
                9.3,
                "/poster/9",
                (today + timedelta(days=14)).isoformat(),
                "coming_soon",
                "Liam Mercer, Freya Thorne, Idris Okafor",
                "UA",
                1,
                0,
            ),
            (
                "Silent Meridian",
                "An investigative journalist boards a trans-continental research vessel in the Arctic Circle where an entire crew vanished without a distress signal.",
                "Thriller",
                "English",
                "2h 12m",
                8.7,
                "/poster/10",
                (today + timedelta(days=21)).isoformat(),
                "coming_soon",
                "Sienna Cole, Henrik Lindqvist, Omar Farooq",
                "UA",
                0,
                0,
            ),
        ]

        conn.executemany(
            """
            INSERT INTO Movies (
                title, description, genre, language, duration, rating,
                poster_url, release_date, status, cast_info, certificate,
                is_trending, is_popular
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            movies,
        )

        theatres = [
            ("PVR ICON: Jubilee Hills", "Hyderabad", "Road No. 36, Jubilee Hills, Hyderabad 500033"),
            ("AMB Cinemas: Gachibowli", "Hyderabad", "Gachibowli - Miyapur Rd, Kondapur, Hyderabad 500084"),
            ("IMAX Vega City: Bannerghatta", "Bengaluru", "Vega City Mall, Bannerghatta Rd, Bengaluru 560076"),
            ("INOX Garuda: MG Road", "Bengaluru", "Garuda Mall, Magrath Road, Bengaluru 560025"),
            ("PVR Phoenix: Lower Parel", "Mumbai", "High Street Phoenix, Lower Parel, Mumbai 400013"),
            ("Cinepolis DLF Avenue: Saket", "Delhi NCR", "DLF Avenue Mall, Saket, New Delhi 110017"),
        ]
        conn.executemany(
            "INSERT INTO Theatres (theatre_name, location, address) VALUES (?, ?, ?)",
            theatres,
        )

        now_showing_rows = conn.execute(
            "SELECT movie_id FROM Movies WHERE status = 'now_showing' ORDER BY movie_id"
        ).fetchall()
        theatre_rows = conn.execute("SELECT theatre_id FROM Theatres ORDER BY theatre_id").fetchall()

        dates = [(today + timedelta(days=offset)).isoformat() for offset in range(3)]
        time_slots = ["10:30 AM", "01:45 PM", "05:15 PM", "08:45 PM"]
        base_prices = [200.0, 220.0, 240.0, 260.0]

        show_records: List[tuple] = []
        for m_idx, movie in enumerate(now_showing_rows):
            seen_t = set()
            unique_theatres = []
            for t_offset in range(4):
                tr = theatre_rows[(m_idx + t_offset) % len(theatre_rows)]
                if tr["theatre_id"] not in seen_t:
                    seen_t.add(tr["theatre_id"])
                    unique_theatres.append(tr)

            for d_idx, show_date in enumerate(dates):
                for t_idx, theatre in enumerate(unique_theatres):
                    for slot in (
                        time_slots[(m_idx + d_idx + t_idx) % 2],
                        time_slots[2 + ((m_idx + t_idx) % 2)],
                    ):
                        price = base_prices[(t_idx + m_idx) % len(base_prices)]
                        show_records.append(
                            (movie["movie_id"], theatre["theatre_id"], show_date, slot, price, 96, "active")
                        )

        conn.executemany(
            """
            INSERT INTO Shows (
                movie_id, theatre_id, show_date, show_time, ticket_price, total_seats, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            show_records,
        )

        all_shows = conn.execute("SELECT show_id, ticket_price FROM Shows ORDER BY show_id").fetchall()
        rows_config = [
            ("A", "Standard", 0.0),
            ("B", "Standard", 0.0),
            ("C", "Standard", 0.0),
            ("D", "Executive", 60.0),
            ("E", "Executive", 60.0),
            ("F", "Executive", 60.0),
            ("G", "Premium", 140.0),
            ("H", "Premium", 140.0),
        ]

        seat_records: List[tuple] = []
        for show in all_shows:
            sid = show["show_id"]
            base = float(show["ticket_price"])
            prebooked = {
                f"D{((sid * 3) % 6) + 3}",
                f"D{((sid * 3) % 6) + 4}",
                f"E{((sid * 5) % 5) + 4}",
                f"E{((sid * 5) % 5) + 5}",
                f"G{((sid * 7) % 8) + 2}",
                f"G{((sid * 7) % 8) + 3}",
                f"B{((sid * 2) % 9) + 2}",
                f"C{((sid * 4) % 8) + 3}",
            }
            for row_letter, seat_type, surcharge in rows_config:
                seat_price = round(base + surcharge, 2)
                for num in range(1, 13):
                    seat_num = f"{row_letter}{num}"
                    status = "booked" if seat_num in prebooked else "available"
                    seat_records.append((sid, seat_num, seat_type, seat_price, status))

        conn.executemany(
            "INSERT INTO Seats (show_id, seat_number, seat_type, price, status) VALUES (?, ?, ?, ?, ?)",
            seat_records,
        )

        # Sample initial booking for demo@moviemagic.com
        first_show = conn.execute("SELECT show_id FROM Shows ORDER BY show_id LIMIT 1").fetchone()
        if first_show:
            sample_seats = conn.execute(
                """
                SELECT seat_id, price FROM Seats
                WHERE show_id = ? AND status = 'available' AND seat_number IN ('F5', 'F6')
                """,
                (first_show["show_id"],),
            ).fetchall()
            if len(sample_seats) == 2:
                bid = f"MM-{today.strftime('%Y%m%d')}-DEMO01"
                total_amt = sum(float(s["price"]) for s in sample_seats) + 50.0
                conn.execute(
                    """
                    INSERT INTO Bookings (
                        booking_id, user_id, show_id, booking_date,
                        total_tickets, total_amount, booking_status
                    ) VALUES (?, ?, ?, ?, ?, ?, 'Confirmed')
                    """,
                    (bid, demo_user_id, first_show["show_id"], now_iso, 2, total_amt),
                )
                for seat in sample_seats:
                    conn.execute("UPDATE Seats SET status = 'booked' WHERE seat_id = ?", (seat["seat_id"],))
                    conn.execute("INSERT INTO Booking_Seats (booking_id, seat_id) VALUES (?, ?)", (bid, seat["seat_id"]))


# ----------------------------------------------------------------------
# Repository Functions (Parameterized SQL)
# ----------------------------------------------------------------------
def create_user(db_path: str, full_name: str, email: str, phone: str, password_hash: str) -> Dict[str, Any]:
    normalized_email = email.strip().lower()
    created_at = datetime.now(timezone.utc).isoformat()
    conn = get_db_connection(db_path)
    try:
        with conn:
            cur = conn.execute(
                """
                INSERT INTO Users (full_name, email, phone, password_hash, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (full_name.strip(), normalized_email, phone.strip(), password_hash, created_at),
            )
            uid = cur.lastrowid
        row = conn.execute("SELECT * FROM Users WHERE user_id = ?", (uid,)).fetchone()
        return dict(row)
    except sqlite3.IntegrityError as exc:
        raise DuplicateEmailError("An account with this email already exists.") from exc
    finally:
        conn.close()


def get_user_by_email(db_path: str, email: str) -> Optional[Dict[str, Any]]:
    conn = get_db_connection(db_path)
    try:
        row = conn.execute("SELECT * FROM Users WHERE LOWER(email) = LOWER(?)", (email.strip(),)).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def get_user_by_id(db_path: str, user_id: int) -> Optional[Dict[str, Any]]:
    conn = get_db_connection(db_path)
    try:
        row = conn.execute("SELECT * FROM Users WHERE user_id = ?", (user_id,)).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def get_filter_options(db_path: str) -> Dict[str, List[str]]:
    conn = get_db_connection(db_path)
    try:
        locations = [r["location"] for r in conn.execute("SELECT DISTINCT location FROM Theatres ORDER BY location")]
        genres = [r["genre"] for r in conn.execute("SELECT DISTINCT genre FROM Movies ORDER BY genre")]
        languages = [r["language"] for r in conn.execute("SELECT DISTINCT language FROM Movies ORDER BY language")]
        return {"locations": locations, "genres": genres, "languages": languages}
    finally:
        conn.close()


def search_movies(
    db_path: str,
    search: str = "",
    genre: str = "",
    language: str = "",
    location: str = "",
    status: str = "",
    sort_by: str = "popularity",
) -> List[Dict[str, Any]]:
    conn = get_db_connection(db_path)
    try:
        clauses: List[str] = []
        params: List[Any] = []

        if search.strip():
            like = f"%{search.strip()}%"
            clauses.append("(m.title LIKE ? OR m.genre LIKE ? OR m.cast_info LIKE ?)")
            params.extend([like, like, like])
        if genre.strip():
            clauses.append("LOWER(m.genre) = LOWER(?)")
            params.append(genre.strip())
        if language.strip():
            clauses.append("LOWER(m.language) = LOWER(?)")
            params.append(language.strip())
        if status.strip():
            clauses.append("m.status = ?")
            params.append(status.strip())
        if location.strip():
            clauses.append(
                """
                EXISTS (
                    SELECT 1 FROM Shows s
                    JOIN Theatres t ON s.theatre_id = t.theatre_id
                    WHERE s.movie_id = m.movie_id
                      AND LOWER(t.location) = LOWER(?)
                      AND s.status = 'active'
                )
                """
            )
            params.append(location.strip())

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        if sort_by == "rating":
            order_sql = "ORDER BY m.rating DESC, m.title ASC"
        elif sort_by == "newest":
            order_sql = "ORDER BY m.release_date DESC, m.rating DESC"
        else:
            order_sql = "ORDER BY m.is_popular DESC, m.is_trending DESC, m.rating DESC"

        rows = conn.execute(
            f"SELECT m.* FROM Movies m {where_sql} {order_sql}",
            params,
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def get_movie_by_id(db_path: str, movie_id: int) -> Optional[Dict[str, Any]]:
    conn = get_db_connection(db_path)
    try:
        row = conn.execute("SELECT * FROM Movies WHERE movie_id = ?", (movie_id,)).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def get_shows_for_movie(
    db_path: str,
    movie_id: int,
    location: str = "",
    show_date: str = "",
) -> List[Dict[str, Any]]:
    conn = get_db_connection(db_path)
    try:
        clauses = ["s.movie_id = ?", "s.status = 'active'"]
        params: List[Any] = [movie_id]
        if location.strip():
            clauses.append("LOWER(t.location) = LOWER(?)")
            params.append(location.strip())
        if show_date.strip():
            clauses.append("s.show_date = ?")
            params.append(show_date.strip())

        rows = conn.execute(
            f"""
            SELECT
                s.show_id, s.movie_id, s.theatre_id, s.show_date, s.show_time,
                s.ticket_price, s.total_seats, s.status,
                t.theatre_name, t.location, t.address,
                (SELECT COUNT(*) FROM Seats st WHERE st.show_id = s.show_id AND st.status = 'available') AS available_seats
            FROM Shows s
            JOIN Theatres t ON s.theatre_id = t.theatre_id
            WHERE {' AND '.join(clauses)}
            ORDER BY s.show_date ASC, t.location ASC, t.theatre_name ASC, s.show_id ASC
            """,
            params,
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def get_show_details(db_path: str, show_id: int) -> Optional[Dict[str, Any]]:
    conn = get_db_connection(db_path)
    try:
        row = conn.execute(
            """
            SELECT
                s.show_id, s.movie_id, s.theatre_id, s.show_date, s.show_time,
                s.ticket_price, s.total_seats, s.status AS show_status,
                m.title AS movie_title, m.genre, m.language, m.duration,
                m.rating, m.poster_url, m.certificate,
                t.theatre_name, t.location, t.address
            FROM Shows s
            JOIN Movies m ON s.movie_id = m.movie_id
            JOIN Theatres t ON s.theatre_id = t.theatre_id
            WHERE s.show_id = ?
            """,
            (show_id,),
        ).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def get_seats_for_show(db_path: str, show_id: int) -> List[Dict[str, Any]]:
    conn = get_db_connection(db_path)
    try:
        rows = conn.execute(
            """
            SELECT seat_id, show_id, seat_number, seat_type, price, status
            FROM Seats
            WHERE show_id = ?
            ORDER BY SUBSTR(seat_number, 1, 1) ASC,
                     CAST(SUBSTR(seat_number, 2) AS INTEGER) ASC
            """,
            (show_id,),
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def create_booking_transaction(
    db_path: str,
    user_id: int,
    show_id: int,
    seat_ids: List[int],
    convenience_fee_per_ticket: float = 25.0,
    max_seats: int = 10,
) -> Dict[str, Any]:
    """Atomically verify seat availability, calculate server-side total, and book seats."""
    unique_seat_ids = list(dict.fromkeys(seat_ids))
    if not unique_seat_ids:
        raise BookingValidationError("Please select at least one available seat.")
    if len(unique_seat_ids) > max_seats:
        raise BookingValidationError(f"Maximum {max_seats} seats can be booked per transaction.")

    conn = get_db_connection(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")

        show_row = conn.execute(
            """
            SELECT s.show_id, s.show_date, s.show_time, s.status,
                   m.title AS movie_title, t.theatre_name, t.location
            FROM Shows s
            JOIN Movies m ON s.movie_id = m.movie_id
            JOIN Theatres t ON s.theatre_id = t.theatre_id
            WHERE s.show_id = ? AND s.status = 'active'
            """,
            (show_id,),
        ).fetchone()
        if not show_row:
            conn.rollback()
            raise BookingValidationError("Selected show was not found or is inactive.")

        placeholders = ",".join("?" for _ in unique_seat_ids)
        seat_rows = conn.execute(
            f"""
            SELECT seat_id, seat_number, seat_type, price, status
            FROM Seats
            WHERE show_id = ? AND seat_id IN ({placeholders})
            ORDER BY SUBSTR(seat_number, 1, 1) ASC,
                     CAST(SUBSTR(seat_number, 2) AS INTEGER) ASC
            """,
            [show_id, *unique_seat_ids],
        ).fetchall()

        if len(seat_rows) != len(unique_seat_ids):
            conn.rollback()
            raise BookingValidationError("One or more selected seats do not belong to this show.")

        unavailable = [r["seat_number"] for r in seat_rows if r["status"] != "available"]
        if unavailable:
            conn.rollback()
            raise SeatConflictError(
                f"Seat(s) {', '.join(unavailable)} are already booked. Please choose other seats."
            )

        # Server-side price calculation (never trusts browser values)
        subtotal = sum(float(r["price"]) for r in seat_rows)
        convenience_fee = round(convenience_fee_per_ticket * len(seat_rows), 2)
        total_amount = round(subtotal + convenience_fee, 2)

        booking_id = f"MM-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{uuid.uuid4().hex[:6].upper()}"
        booking_date = datetime.now(timezone.utc).isoformat()

        for seat in seat_rows:
            cur = conn.execute(
                """
                UPDATE Seats SET status = 'booked'
                WHERE seat_id = ? AND show_id = ? AND status = 'available'
                """,
                (seat["seat_id"], show_id),
            )
            if cur.rowcount != 1:
                conn.rollback()
                raise SeatConflictError(f"Seat {seat['seat_number']} was booked by another customer.")

        conn.execute(
            """
            INSERT INTO Bookings (
                booking_id, user_id, show_id, booking_date,
                total_tickets, total_amount, booking_status
            ) VALUES (?, ?, ?, ?, ?, ?, 'Confirmed')
            """,
            (booking_id, user_id, show_id, booking_date, len(seat_rows), total_amount),
        )
        conn.executemany(
            "INSERT INTO Booking_Seats (booking_id, seat_id) VALUES (?, ?)",
            [(booking_id, seat["seat_id"]) for seat in seat_rows],
        )

        conn.commit()
        return {
            "booking_id": booking_id,
            "user_id": user_id,
            "show_id": show_id,
            "booking_date": booking_date,
            "total_tickets": len(seat_rows),
            "subtotal": round(subtotal, 2),
            "convenience_fee": convenience_fee,
            "total_amount": total_amount,
            "booking_status": "Confirmed",
            "seats": [r["seat_number"] for r in seat_rows],
            "movie_title": show_row["movie_title"],
            "theatre_name": show_row["theatre_name"],
            "location": show_row["location"],
            "show_date": show_row["show_date"],
            "show_time": show_row["show_time"],
        }
    except Exception:
        if conn.in_transaction:
            conn.rollback()
        raise
    finally:
        conn.close()


def log_notification(db_path: str, booking_id: str, result: Dict[str, Any]) -> None:
    conn = get_db_connection(db_path)
    try:
        with conn:
            conn.execute(
                """
                INSERT INTO Notification_Logs (
                    booking_id, channel, recipient, subject,
                    message_preview, delivery_status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    booking_id,
                    result.get("channel", "local-simulated"),
                    result.get("recipient", ""),
                    result.get("subject", ""),
                    result.get("message_preview", ""),
                    result.get("status", "sent"),
                    result.get("sent_at", datetime.now(timezone.utc).isoformat()),
                ),
            )
    finally:
        conn.close()


def get_booking_details(db_path: str, booking_id: str, user_id: Optional[int] = None) -> Optional[Dict[str, Any]]:
    conn = get_db_connection(db_path)
    try:
        sql = """
            SELECT
                b.booking_id, b.user_id, b.show_id, b.booking_date,
                b.total_tickets, b.total_amount, b.booking_status,
                u.full_name AS customer_name, u.email AS customer_email, u.phone AS customer_phone,
                s.show_date, s.show_time,
                m.movie_id, m.title AS movie_title, m.genre, m.language,
                m.duration, m.certificate, m.poster_url,
                t.theatre_name, t.location, t.address
            FROM Bookings b
            JOIN Users u ON b.user_id = u.user_id
            JOIN Shows s ON b.show_id = s.show_id
            JOIN Movies m ON s.movie_id = m.movie_id
            JOIN Theatres t ON s.theatre_id = t.theatre_id
            WHERE b.booking_id = ?
        """
        params: List[Any] = [booking_id]
        if user_id is not None:
            sql += " AND b.user_id = ?"
            params.append(user_id)

        row = conn.execute(sql, params).fetchone()
        if not row:
            return None

        booking = dict(row)
        seat_rows = conn.execute(
            """
            SELECT st.seat_number, st.seat_type, st.price
            FROM Booking_Seats bs
            JOIN Seats st ON bs.seat_id = st.seat_id
            WHERE bs.booking_id = ?
            ORDER BY SUBSTR(st.seat_number, 1, 1) ASC,
                     CAST(SUBSTR(st.seat_number, 2) AS INTEGER) ASC
            """,
            (booking_id,),
        ).fetchall()
        booking["seats"] = [dict(sr) for sr in seat_rows]
        booking["seat_numbers"] = [sr["seat_number"] for sr in seat_rows]

        notif_row = conn.execute(
            """
            SELECT channel, delivery_status, subject, message_preview, created_at
            FROM Notification_Logs
            WHERE booking_id = ?
            ORDER BY log_id DESC LIMIT 1
            """,
            (booking_id,),
        ).fetchone()
        booking["notification"] = dict(notif_row) if notif_row else None
        return booking
    finally:
        conn.close()


def get_user_bookings(db_path: str, user_id: int) -> List[Dict[str, Any]]:
    conn = get_db_connection(db_path)
    try:
        rows = conn.execute(
            """
            SELECT
                b.booking_id, b.booking_date, b.total_tickets, b.total_amount, b.booking_status,
                s.show_id, s.show_date, s.show_time,
                m.movie_id, m.title AS movie_title, m.language, m.poster_url,
                t.theatre_name, t.location
            FROM Bookings b
            JOIN Shows s ON b.show_id = s.show_id
            JOIN Movies m ON s.movie_id = m.movie_id
            JOIN Theatres t ON s.theatre_id = t.theatre_id
            WHERE b.user_id = ?
            ORDER BY b.booking_date DESC
            """,
            (user_id,),
        ).fetchall()

        bookings: List[Dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            seat_rows = conn.execute(
                """
                SELECT st.seat_number
                FROM Booking_Seats bs
                JOIN Seats st ON bs.seat_id = st.seat_id
                WHERE bs.booking_id = ?
                ORDER BY SUBSTR(st.seat_number, 1, 1) ASC,
                         CAST(SUBSTR(st.seat_number, 2) AS INTEGER) ASC
                """,
                (item["booking_id"],),
            ).fetchall()
            item["seat_numbers"] = [sr["seat_number"] for sr in seat_rows]
            bookings.append(item)
        return bookings
    finally:
        conn.close()


def save_contact_message(db_path: str, name: str, email: str, subject: str, message: str) -> None:
    conn = get_db_connection(db_path)
    try:
        with conn:
            conn.execute(
                """
                INSERT INTO Contact_Messages (name, email, subject, message, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    name.strip(),
                    email.strip().lower(),
                    subject.strip(),
                    message.strip(),
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
    finally:
        conn.close()


# ----------------------------------------------------------------------
# Flask Application Factory & Routes
# ----------------------------------------------------------------------
def create_app(config_class: type = Config) -> Flask:
    app = Flask(__name__, template_folder="templates")
    app.config.from_object(config_class)

    init_db(app.config["SQLITE_DB_PATH"])

    def get_csrf_token() -> str:
        token = session.get("_csrf_token")
        if not token:
            token = secrets.token_hex(32)
            session["_csrf_token"] = token
        return token

    def is_safe_redirect_url(target: Optional[str]) -> bool:
        if not target:
            return False
        parsed = urlparse(target)
        return not parsed.scheme and not parsed.netloc and target.startswith("/")

    @app.before_request
    def load_user_and_verify_csrf() -> Optional[Response]:
        g.user = None
        user_id = session.get("user_id")
        if user_id is not None:
            user = get_user_by_id(app.config["SQLITE_DB_PATH"], int(user_id))
            if user:
                g.user = user
            else:
                session.clear()

        if request.method in ("POST", "PUT", "PATCH", "DELETE"):
            expected = session.get("_csrf_token", "")
            submitted = request.form.get("csrf_token") or request.headers.get("X-CSRFToken", "")
            if not expected or not submitted or not hmac.compare_digest(expected, submitted):
                flash("Security verification failed or session expired. Please try again.", "error")
                return redirect(request.referrer or url_for("index"))
        return None

    @app.after_request
    def set_security_headers(response: Response) -> Response:
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
        response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
        return response

    @app.context_processor
    def inject_globals() -> Dict[str, Any]:
        return {
            "csrf_token": get_csrf_token,
            "current_user": getattr(g, "user", None),
            "currency_symbol": app.config["CURRENCY_SYMBOL"],
            "convenience_fee": app.config["CONVENIENCE_FEE_PER_TICKET"],
            "max_seats_per_booking": app.config["MAX_SEATS_PER_BOOKING"],
            "db_backend": app.config["DB_BACKEND"],
            "notification_backend": app.config["NOTIFICATION_BACKEND"],
        }

    def login_required(view: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(view)
        def wrapped(*args: Any, **kwargs: Any) -> Any:
            if g.user is None:
                flash("Please log in to continue with your booking.", "warning")
                next_url = request.full_path if request.query_string else request.path
                return redirect(url_for("login", next=next_url))
            return view(*args, **kwargs)

        return wrapped

    # ------------------------------------------------------------------
    # Route 1: Homepage -> index.html
    # ------------------------------------------------------------------
    @app.route("/")
    def index():
        db_path = app.config["SQLITE_DB_PATH"]
        search = request.args.get("search", "").strip()
        location = request.args.get("location", "").strip()
        genre = request.args.get("genre", "").strip()

        filters = get_filter_options(db_path)
        all_matching = search_movies(db_path, search=search, genre=genre, location=location)
        has_filters = bool(search or location or genre)

        trending_movies = [m for m in all_matching if m["is_trending"] and m["status"] == "now_showing"]
        now_showing_movies = [m for m in all_matching if m["status"] == "now_showing"]
        coming_soon_movies = [m for m in all_matching if m["status"] == "coming_soon"]
        featured_movies = [m for m in all_matching if m["is_popular"] and m["status"] == "now_showing"]
        hero_movie = trending_movies[0] if trending_movies else (now_showing_movies[0] if now_showing_movies else None)

        return render_template(
            "index.html",
            hero_movie=hero_movie,
            trending_movies=trending_movies,
            now_showing_movies=now_showing_movies,
            coming_soon_movies=coming_soon_movies,
            featured_movies=featured_movies,
            filtered_movies=all_matching,
            has_filters=has_filters,
            locations=filters["locations"],
            genres=filters["genres"],
            selected_search=search,
            selected_location=location,
            selected_genre=genre,
        )

    # ------------------------------------------------------------------
    # Auth Routes -> pages.html
    # ------------------------------------------------------------------
    @app.route("/register", methods=["GET", "POST"])
    def register():
        if g.user is not None:
            return redirect(url_for("index"))

        if request.method == "POST":
            full_name = request.form.get("full_name", "").strip()
            email = request.form.get("email", "").strip()
            phone = request.form.get("phone", "").strip()
            password = request.form.get("password", "")
            confirm_password = request.form.get("confirm_password", "")

            errors: List[str] = []
            if len(full_name) < 2 or len(full_name) > 80:
                errors.append("Full name must be between 2 and 80 characters.")
            if not EMAIL_REGEX.match(email):
                errors.append("Please enter a valid email address.")
            if not PHONE_REGEX.match(phone):
                errors.append("Please enter a valid phone number (8-18 digits).")
            if len(password) < 8:
                errors.append("Password must be at least 8 characters long.")
            if password != confirm_password:
                errors.append("Password and confirm password do not match.")

            if errors:
                for err in errors:
                    flash(err, "error")
                return (
                    render_template(
                        "pages.html",
                        page="register",
                        form_data={"full_name": full_name, "email": email, "phone": phone},
                    ),
                    400,
                )

            try:
                user = create_user(
                    app.config["SQLITE_DB_PATH"],
                    full_name=full_name,
                    email=email,
                    phone=phone,
                    password_hash=generate_password_hash(password),
                )
            except DuplicateEmailError:
                flash("An account with this email already exists. Please log in.", "error")
                return (
                    render_template(
                        "pages.html",
                        page="register",
                        form_data={"full_name": full_name, "email": email, "phone": phone},
                    ),
                    409,
                )

            session.clear()
            session["user_id"] = user["user_id"]
            session["_csrf_token"] = secrets.token_hex(32)
            flash(f"Welcome to Movie Magic, {user['full_name']}!", "success")
            return redirect(url_for("index"))

        return render_template("pages.html", page="register", form_data={})

    @app.route("/login", methods=["GET", "POST"])
    def login():
        if g.user is not None:
            return redirect(url_for("index"))

        next_url = request.args.get("next", "") or request.form.get("next", "")

        if request.method == "POST":
            email = request.form.get("email", "").strip()
            password = request.form.get("password", "")
            remember = request.form.get("remember") == "on"

            if not email or not password:
                flash("Please enter both email address and password.", "error")
                return render_template("pages.html", page="login", email=email, next_url=next_url), 400

            user = get_user_by_email(app.config["SQLITE_DB_PATH"], email)
            if not user or not check_password_hash(user["password_hash"], password):
                flash("Invalid email address or password.", "error")
                return render_template("pages.html", page="login", email=email, next_url=next_url), 401

            session.clear()
            session["user_id"] = user["user_id"]
            session.permanent = remember
            session["_csrf_token"] = secrets.token_hex(32)

            flash(f"Welcome back, {user['full_name']}!", "success")
            if is_safe_redirect_url(next_url):
                return redirect(next_url)
            return redirect(url_for("index"))

        return render_template("pages.html", page="login", email="", next_url=next_url)

    @app.route("/logout", methods=["GET", "POST"])
    def logout():
        session.clear()
        flash("You have been logged out securely.", "info")
        return redirect(url_for("index"))

    # ------------------------------------------------------------------
    # Movie Listing & Details -> pages.html
    # ------------------------------------------------------------------
    @app.route("/movies")
    def movies():
        db_path = app.config["SQLITE_DB_PATH"]
        search = request.args.get("search", "").strip()
        genre = request.args.get("genre", "").strip()
        language = request.args.get("language", "").strip()
        location = request.args.get("location", "").strip()
        status = request.args.get("status", "").strip()
        sort_by = request.args.get("sort", "popularity").strip()

        if sort_by not in ("popularity", "rating", "newest"):
            sort_by = "popularity"

        filters = get_filter_options(db_path)
        movie_list = search_movies(
            db_path,
            search=search,
            genre=genre,
            language=language,
            location=location,
            status=status,
            sort_by=sort_by,
        )

        return render_template(
            "pages.html",
            page="movies",
            movies=movie_list,
            locations=filters["locations"],
            genres=filters["genres"],
            languages=filters["languages"],
            selected_search=search,
            selected_genre=genre,
            selected_language=language,
            selected_location=location,
            selected_status=status,
            selected_sort=sort_by,
        )

    @app.route("/movie/<int:movie_id>")
    def movie_details(movie_id: int):
        db_path = app.config["SQLITE_DB_PATH"]
        movie = get_movie_by_id(db_path, movie_id)
        if not movie:
            abort(404)

        selected_location = request.args.get("location", "").strip()
        selected_date = request.args.get("date", "").strip()

        all_shows = get_shows_for_movie(db_path, movie_id)
        available_dates = sorted({s["show_date"] for s in all_shows})
        available_locations = sorted({s["location"] for s in all_shows})

        if not selected_date and available_dates:
            selected_date = available_dates[0]

        filtered_shows = get_shows_for_movie(
            db_path,
            movie_id,
            location=selected_location,
            show_date=selected_date,
        )

        theatres_map: Dict[int, Dict[str, Any]] = {}
        for show in filtered_shows:
            tid = show["theatre_id"]
            if tid not in theatres_map:
                theatres_map[tid] = {
                    "theatre_id": tid,
                    "theatre_name": show["theatre_name"],
                    "location": show["location"],
                    "address": show["address"],
                    "shows": [],
                }
            theatres_map[tid]["shows"].append(show)

        cast_list = [c.strip() for c in movie.get("cast_info", "").split(",") if c.strip()]

        return render_template(
            "pages.html",
            page="movie_details",
            movie=movie,
            cast_list=cast_list,
            theatres=list(theatres_map.values()),
            available_dates=available_dates,
            available_locations=available_locations,
            selected_location=selected_location,
            selected_date=selected_date,
        )

    # ------------------------------------------------------------------
    # Seat Selection, Booking, Confirmation & History -> pages.html
    # ------------------------------------------------------------------
    @app.route("/seats/<int:show_id>")
    @login_required
    def seats(show_id: int):
        db_path = app.config["SQLITE_DB_PATH"]
        show = get_show_details(db_path, show_id)
        if not show or show["show_status"] != "active":
            abort(404)

        seat_list = get_seats_for_show(db_path, show_id)
        rows_grouped: Dict[str, Dict[str, Any]] = defaultdict(
            lambda: {"seat_type": "Standard", "price": 0.0, "seats": []}
        )
        for seat in seat_list:
            row_letter = seat["seat_number"][0]
            rows_grouped[row_letter]["seat_type"] = seat["seat_type"]
            rows_grouped[row_letter]["price"] = seat["price"]
            rows_grouped[row_letter]["seats"].append(seat)

        ordered_rows = [
            {
                "row_letter": rl,
                "seat_type": info["seat_type"],
                "price": info["price"],
                "seats": info["seats"],
            }
            for rl, info in sorted(rows_grouped.items())
        ]
        available_count = sum(1 for s in seat_list if s["status"] == "available")

        return render_template(
            "pages.html",
            page="seats",
            show=show,
            seat_rows=ordered_rows,
            available_count=available_count,
            total_seats=len(seat_list),
        )

    @app.route("/book/<int:show_id>", methods=["POST"])
    @login_required
    def book(show_id: int):
        db_path = app.config["SQLITE_DB_PATH"]
        raw_seat_ids = request.form.getlist("seat_ids")

        seat_ids: List[int] = []
        for raw_id in raw_seat_ids:
            try:
                parsed = int(raw_id)
                if parsed > 0:
                    seat_ids.append(parsed)
            except (TypeError, ValueError):
                flash("Invalid seat selection submitted.", "error")
                return redirect(url_for("seats", show_id=show_id)), 400

        if not seat_ids:
            flash("Please check at least one available seat before confirming.", "warning")
            return redirect(url_for("seats", show_id=show_id)), 400

        try:
            summary = create_booking_transaction(
                db_path=db_path,
                user_id=g.user["user_id"],
                show_id=show_id,
                seat_ids=seat_ids,
                convenience_fee_per_ticket=app.config["CONVENIENCE_FEE_PER_TICKET"],
                max_seats=app.config["MAX_SEATS_PER_BOOKING"],
            )
        except SeatConflictError as exc:
            flash(str(exc), "error")
            return redirect(url_for("seats", show_id=show_id)), 409
        except BookingValidationError as exc:
            flash(str(exc), "error")
            return redirect(url_for("seats", show_id=show_id)), 400

        notif = send_sns_notification(
            {
                **summary,
                "customer_name": g.user["full_name"],
                "customer_email": g.user["email"],
                "currency": app.config["CURRENCY_SYMBOL"],
            },
            backend=app.config["NOTIFICATION_BACKEND"],
            aws_region=app.config["AWS_REGION"],
            sns_topic_arn=app.config["SNS_TOPIC_ARN"],
        )
        log_notification(db_path, summary["booking_id"], notif)

        flash("Your movie tickets have been successfully booked!", "success")
        return redirect(url_for("confirmation", booking_id=summary["booking_id"]))

    @app.route("/confirmation/<booking_id>")
    @login_required
    def confirmation(booking_id: str):
        booking = get_booking_details(
            app.config["SQLITE_DB_PATH"],
            booking_id=booking_id,
            user_id=g.user["user_id"],
        )
        if not booking:
            abort(404)

        ticket_subtotal = sum(float(s["price"]) for s in booking["seats"])
        convenience_total = round(max(0.0, float(booking["total_amount"]) - ticket_subtotal), 2)

        return render_template(
            "pages.html",
            page="confirmation",
            booking=booking,
            ticket_subtotal=round(ticket_subtotal, 2),
            convenience_total=convenience_total,
        )

    @app.route("/my-bookings")
    @login_required
    def my_bookings():
        bookings = get_user_bookings(app.config["SQLITE_DB_PATH"], g.user["user_id"])
        return render_template("pages.html", page="bookings", bookings=bookings)

    # ------------------------------------------------------------------
    # About & Contact -> pages.html
    # ------------------------------------------------------------------
    @app.route("/about")
    def about():
        return render_template("pages.html", page="about")

    @app.route("/contact", methods=["GET", "POST"])
    def contact():
        if request.method == "POST":
            name = request.form.get("name", "").strip()
            email = request.form.get("email", "").strip()
            subject = request.form.get("subject", "").strip()
            message = request.form.get("message", "").strip()

            errors: List[str] = []
            if len(name) < 2:
                errors.append("Please enter your full name (at least 2 characters).")
            if not EMAIL_REGEX.match(email):
                errors.append("Please enter a valid email address.")
            if len(subject) < 3:
                errors.append("Please enter a subject.")
            if len(message) < 10:
                errors.append("Message must be at least 10 characters long.")

            if errors:
                for err in errors:
                    flash(err, "error")
                return (
                    render_template(
                        "pages.html",
                        page="contact",
                        form_data={"name": name, "email": email, "subject": subject, "message": message},
                    ),
                    400,
                )

            save_contact_message(app.config["SQLITE_DB_PATH"], name, email, subject, message)
            flash("Thank you for reaching out! Your message has been saved.", "success")
            return redirect(url_for("contact"))

        return render_template("pages.html", page="contact", form_data={})

    # ------------------------------------------------------------------
    # Offline-Safe Cinematic SVG Posters & Health Check
    # ------------------------------------------------------------------
    @app.route("/poster/<int:movie_id>")
    def movie_poster(movie_id: int):
        movie = get_movie_by_id(app.config["SQLITE_DB_PATH"], movie_id)
        if not movie:
            abort(404)

        palettes = {
            "Sci-Fi": ("#090d24", "#1b2a5b", "#38bdf8", "#e11d48"),
            "Thriller": ("#12080d", "#3b0a18", "#e50914", "#f59e0b"),
            "Romance": ("#1a0b1e", "#4c1d4b", "#ec4899", "#fb7185"),
            "Action": ("#0d0f17", "#2d142c", "#e50914", "#3b82f6"),
            "Drama": ("#11131a", "#2b2d42", "#8b5cf6", "#f43f5e"),
            "Horror": ("#070709", "#24070c", "#dc2626", "#991b1b"),
            "Comedy": ("#111827", "#312e81", "#f59e0b", "#ef4444"),
            "Fantasy": ("#0b1026", "#311042", "#a855f7", "#38bdf8"),
        }
        c1, c2, accent, glow = palettes.get(
            movie["genre"], ("#0f172a", "#1e1b4b", "#e50914", "#6366f1")
        )

        title = html.escape(movie["title"])
        genre = html.escape(movie["genre"].upper())
        lang = html.escape(movie["language"].upper())
        cert = html.escape(movie.get("certificate", "UA"))
        rating = f"{float(movie['rating']):.1f}"

        words = title.split()
        if len(words) <= 2 and len(title) <= 16:
            line1, line2 = title, ""
        else:
            mid = max(1, len(words) // 2)
            line1 = " ".join(words[:mid])
            line2 = " ".join(words[mid:])

        svg = f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 400 560" width="400" height="560">
  <defs>
    <linearGradient id="bg" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0%" stop-color="{c1}"/>
      <stop offset="55%" stop-color="{c2}"/>
      <stop offset="100%" stop-color="#05060a"/>
    </linearGradient>
    <radialGradient id="halo" cx="50%" cy="38%" r="46%">
      <stop offset="0%" stop-color="{accent}" stop-opacity="0.55"/>
      <stop offset="60%" stop-color="{glow}" stop-opacity="0.18"/>
      <stop offset="100%" stop-color="#000000" stop-opacity="0"/>
    </radialGradient>
    <linearGradient id="vignette" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="#000" stop-opacity="0.2"/>
      <stop offset="55%" stop-color="#000" stop-opacity="0.05"/>
      <stop offset="100%" stop-color="#05060a" stop-opacity="0.96"/>
    </linearGradient>
  </defs>
  <rect width="400" height="560" fill="url(#bg)"/>
  <rect width="400" height="560" fill="url(#halo)"/>
  <circle cx="200" cy="200" r="115" fill="none" stroke="{accent}" stroke-opacity="0.35" stroke-width="2"/>
  <circle cx="200" cy="200" r="85" fill="{glow}" fill-opacity="0.12" stroke="{glow}" stroke-opacity="0.45" stroke-width="1.5"/>
  <polygon points="200,118 256,236 144,236" fill="none" stroke="#ffffff" stroke-opacity="0.22" stroke-width="2"/>
  <circle cx="200" cy="198" r="24" fill="{accent}" fill-opacity="0.88"/>
  <polygon points="194,187 214,198 194,209" fill="#ffffff"/>
  <rect width="400" height="560" fill="url(#vignette)"/>
  <rect x="24" y="24" width="76" height="28" rx="6" fill="#000000" fill-opacity="0.65" stroke="{accent}" stroke-opacity="0.7"/>
  <text x="62" y="43" text-anchor="middle" fill="#ffffff" font-family="Segoe UI, Arial, sans-serif" font-size="12" font-weight="700">{cert} | {lang[:3]}</text>
  <rect x="308" y="24" width="68" height="28" rx="6" fill="{accent}"/>
  <text x="342" y="43" text-anchor="middle" fill="#ffffff" font-family="Segoe UI, Arial, sans-serif" font-size="13" font-weight="800">&#9733; {rating}</text>
  <text x="200" y="376" text-anchor="middle" fill="{accent}" font-family="Segoe UI, Arial, sans-serif" font-size="12" font-weight="700" letter-spacing="3.5">{genre} EXPERIENCE</text>
  <text x="200" y="{424 if line2 else 442}" text-anchor="middle" fill="#ffffff" font-family="Segoe UI, Arial, sans-serif" font-size="30" font-weight="800">{line1}</text>
  {f'<text x="200" y="462" text-anchor="middle" fill="#e2e8f0" font-family="Segoe UI, Arial, sans-serif" font-size="28" font-weight="800">{line2}</text>' if line2 else ''}
  <line x1="110" y1="494" x2="290" y2="494" stroke="#ffffff" stroke-opacity="0.2" stroke-width="1"/>
  <text x="200" y="520" text-anchor="middle" fill="#94a3b8" font-family="Segoe UI, Arial, sans-serif" font-size="11" font-weight="600" letter-spacing="2.5">MOVIE MAGIC ORIGINALS</text>
</svg>"""
        return Response(svg, mimetype="image/svg+xml", headers={"Cache-Control": "public, max-age=3600"})

    @app.route("/health")
    def health():
        return {
            "status": "ok",
            "app": "Movie Magic",
            "db_backend": app.config["DB_BACKEND"],
            "notification_backend": app.config["NOTIFICATION_BACKEND"],
        }, 200

    # ------------------------------------------------------------------
    # Error Handlers -> pages.html
    # ------------------------------------------------------------------
    @app.errorhandler(404)
    def not_found(_err):
        return (
            render_template(
                "pages.html",
                page="error",
                error_code=404,
                error_title="Scene Not Found",
                error_message="The page, movie, or booking you requested could not be found.",
            ),
            404,
        )

    @app.errorhandler(500)
    def server_error(_err):
        logger.exception("Unhandled server error")
        return (
            render_template(
                "pages.html",
                page="error",
                error_code=500,
                error_title="Unexpected Server Error",
                error_message="Something went wrong while processing your request. Please try again.",
            ),
            500,
        )

    return app


app = create_app()

if __name__ == "__main__":
    app.run(
        host=app.config["APP_HOST"],
        port=app.config["APP_PORT"],
        debug=app.config["DEBUG"],
    )
