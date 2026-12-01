# Firebase Notification Manager – Notification Topics

A Python Flask-based notification management system that integrates **Firebase Cloud Messaging (FCM)** with a **MySQL database** to send push notifications to individual users, selected groups of users, and Firebase topics.

The application provides a web interface for composing notifications, managing reusable message templates, selecting recipients, sending bulk notifications, and tracking notification delivery progress.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Key Features](#key-features)
- [Technology Stack](#technology-stack)
- [Project Structure](#project-structure)
- [System Architecture](#system-architecture)
- [Notification Delivery Methods](#notification-delivery-methods)
- [Database Models](#database-models)
- [Application Workflow](#application-workflow)
- [Prerequisites](#prerequisites)
- [Installation and Setup](#installation-and-setup)
- [Configuration](#configuration)
- [Running the Application](#running-the-application)
- [Important API Routes](#important-api-routes)
- [Firebase Integration](#firebase-integration)
- [Security Considerations](#security-considerations)
- [Limitations and Future Improvements](#limitations-and-future-improvements)

---

## Project Overview

The Firebase Notification Manager is designed to simplify the process of sending push notifications to application users.

Instead of manually sending notifications through the Firebase Console, this project provides a centralized web application where an administrator can:

1. Compose a notification using a title and message.
2. Select individual users or groups of users.
3. Send notifications using Firebase Cloud Messaging.
4. Send notifications to Firebase topics.
5. Save frequently used messages as reusable templates.
6. Monitor notification-sending progress.
7. View notification records and delivery results.

The application uses Flask for the backend, MySQL for storing application data, and Firebase Admin SDK for communicating with Firebase Cloud Messaging.

---

## Key Features

### 1. User-Based Push Notifications

- Retrieve users and their registered device information from MySQL.
- Select users based on their user IDs or BluBoy IDs.
- Retrieve Firebase device registration tokens.
- Send notifications to selected users.
- Identify users who do not have valid device tokens.
- Track successful and unsuccessful notification attempts.

### 2. Topic-Based Notifications

- Retrieve available Firebase topic names from the database.
- Select a topic from the web interface.
- Compose a notification title and message.
- Send the notification to the selected Firebase topic.
- Record topic notification details in the database.

Topic-based notifications are useful when a message needs to reach a group of devices subscribed to the same Firebase topic.

### 3. Notification Templates

- Create and save notification templates.
- Store reusable notification titles and messages.
- Fetch previously saved templates.
- Update existing templates.
- Reuse saved messages instead of composing them repeatedly.

### 4. Bulk Notification Sending

- Send notifications to multiple users.
- Process recipients in batches.
- Use background threads for bulk notification operations.
- Track sending progress through a status file.
- Display completed-user information in the interface.

### 5. User Selection and Search

- Search for users.
- Select individual users.
- Select all users.
- Deselect all users.
- Choose recipients using different selection methods.

### 6. Notification Tracking

- Store notification information in MySQL.
- Track notification-sending results.
- Display recipient and device information.
- Maintain topic notification logs.

---

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Main programming language |
| Flask | Backend web framework |
| MySQL | Relational database |
| SQLAlchemy | Database ORM |
| Flask-Migrate | Database migration management |
| Flask-Login | Login and session management |
| Firebase Admin SDK | Firebase integration |
| Firebase Cloud Messaging | Push notification delivery |
| PyMySQL | MySQL connectivity through SQLAlchemy |
| mysql-connector-python | Direct MySQL connectivity |
| HTML | Web page structure |
| CSS | Frontend styling |
| JavaScript | Frontend interactions and API requests |
| Postman | API testing |
| MySQL Workbench | Database management |
| Visual Studio Code | Development environment |

---

## Project Structure

The repository is organized into the following major components:

```text
NotificationManager-NotificationTopics/
│
├── app/
│   ├── controllers/
│   │   └── notification_controller.py
│   │
│   ├── templates/
│   │   ├── index.html
│   │   ├── options.html
│   │   ├── selection.html
│   │   └── topics.html
│   │
│   ├── static/
│   │   ├── scripts.js
│   │   ├── styles.css
│   │   ├── styles_topic.css
│   │   └── styles_options.css
│   │
│   ├── __init__.py
│   ├── models.py
│   └── routes.py
│
├── config.py
├── notifier.cfg
├── requirements.txt
├── run.py
├── .gitignore
└── README.md
```

*Note: The structure above highlights the main application files. Supporting static assets and other files may also be present in the repository.*

### File Descriptions

#### `run.py`

The application entry point.

It imports the Flask application and starts the development server.

#### `config.py`

Contains configuration-related logic, including Firebase credentials and database configuration.

#### `notifier.cfg`

Stores application configuration values, including:

- Flask secret key.
- Firebase service-account file paths.
- MySQL host.
- MySQL username.
- MySQL password.
- Database name.

#### `app/__init__.py`

Initializes the Flask application.

Responsibilities include:

- Creating the Flask application instance.
- Loading configuration.
- Initializing SQLAlchemy.
- Configuring Flask-Migrate.
- Initializing Firebase Admin SDK.
- Configuring Flask-Login.
- Registering application routes.

#### `app/models.py`

Defines the SQLAlchemy database models used by the application.

These models represent users, registered devices, notification templates, notification records, and login users.

#### `app/routes.py`

Defines the application's Flask routes.

It handles:

- Login and logout.
- Rendering application pages.
- Fetching and saving notification templates.
- Sending notifications.
- Fetching notification records.
- Fetching Firebase topics.
- Starting bulk notification operations.
- Tracking notification progress.

#### `app/controllers/notification_controller.py`

Contains the main notification-processing logic.

Responsibilities include:

- Retrieving device tokens.
- Sending Firebase multicast messages.
- Processing notifications in batches.
- Handling missing or unsuccessful device tokens.
- Running bulk notification tasks in background threads.
- Retrieving Firebase topic names.
- Logging topic notifications.

#### `app/templates/`

Contains the HTML templates used to render the web application.

- `index.html` – Main notification interface.
- `options.html` – Navigation between notification options.
- `selection.html` – User selection and bulk notification interface.
- `topics.html` – Topic-based notification interface.

#### `app/static/`

Contains frontend JavaScript and CSS files.

- `scripts.js` – Handles user selection, searching, template operations, notification requests, and progress updates.
- CSS files – Define the appearance and layout of the application pages.

---

## System Architecture

The application follows a Flask-based web architecture.

```text
                  Administrator
                       |
                       |
                       v
                Web Application
                HTML / CSS / JS
                       |
                       |
                       v
                  Flask Backend
                       |
             +---------+----------+
             |                    |
             v                    v
        MySQL Database       Firebase Admin SDK
             |                    |
             |                    v
             |              Firebase Cloud
             |              Messaging (FCM)
             |                    |
             v                    v
       User and Device       Push Notifications
          Records              to Devices
```

### Main Components

**Frontend Layer**

Provides the interface for composing messages, selecting recipients, managing templates, and viewing notification progress.

**Backend Layer**

Uses Flask routes to receive frontend requests, validate input, interact with the database, and trigger notification operations.

**Database Layer**

Stores user information, device registration tokens, notification templates, notification records, and login information.

**Firebase Layer**

Uses Firebase Admin SDK to send push notifications to device registration tokens or subscribed Firebase topics.

---

## Notification Delivery Methods

This project supports two major notification delivery approaches.

### 1. Device Token-Based Notifications

In this approach, notifications are sent directly to selected users through their Firebase device registration tokens.

The workflow is:

1. The administrator selects users.
2. The backend receives the selected user identifiers.
3. The application queries the `users` and `user_devices` tables.
4. Firebase device tokens are retrieved.
5. The backend creates a Firebase multicast message.
6. Firebase Cloud Messaging processes the message.
7. The application records successful and failed delivery attempts.

The application also identifies users who do not have registered device tokens.

This approach is useful when notifications need to be sent to specific users or selected groups.

### 2. Topic-Based Notifications

Firebase topics allow multiple devices to receive the same notification through a shared topic subscription.

The workflow is:

1. The frontend requests the available topic names.
2. The backend retrieves topic names from the MySQL `Topics` table.
3. The administrator selects a topic.
4. The administrator enters the notification title and message.
5. The frontend sends the information to the Flask backend.
6. The backend creates a Firebase notification message.
7. Firebase Admin SDK sends the message to the selected topic.
8. The application logs the notification details.

**Important:** Storing a topic name in the MySQL database does not automatically subscribe devices to that Firebase topic. Device subscription must be implemented separately, typically through the Firebase client SDK or Firebase Admin SDK topic-management APIs.

---

## Database Models

The application defines the following major SQLAlchemy models.

### 1. User

Represents application users.

Important fields include:

- `user_id` – Unique user identifier.
- `player_name` – User or player name.
- `bluboy_id` – BluBoy identifier associated with the user.

### 2. UserDevice

Stores device information associated with users.

Important fields include:

- `device_id` – Unique device identifier.
- `user_id` – Associated user identifier.
- `auth_key` – Authentication-related device information.
- `socket_id` – Device socket identifier.
- `device_token` – Firebase registration token.
- `device_type` – Device platform indicator.
- `device_name` – Device name.
- `device_unique_id` – Unique device identifier.
- `app_version` – Application version.
- `is_root` – Root-device indicator.
- `ip_address` – Device IP address.
- Timestamp fields.

The `device_token` field is particularly important because it is used to deliver device-targeted notifications.

### 3. Templates

Stores reusable notification messages.

Important fields:

- `title` – Template title.
- `message` – Template message.

### 4. Notification

Stores notification records.

Important fields:

- `notification_id` – Unique notification identifier.
- `title` – Notification title.
- `message` – Notification message.
- `users` – JSON data representing recipients.
- `sender` – User who initiated the notification.
- `timestamp` – Notification creation time.

### 5. LoginUser

Stores application login information.

Important fields:

- `id` – Unique record identifier.
- `username` – Login username.
- `password` – Stored password value.

The project also interacts with database tables such as `Topics`, `TopicsLogs`, and `Uninstalled` through its notification controller.

---

## Application Workflow

### User-Based Notification Workflow

```text
Administrator Login
        |
        v
Open Notification Interface
        |
        v
Select Users
        |
        v
Enter Notification Title
        |
        v
Enter Notification Message
        |
        v
Submit Notification
        |
        v
Flask Backend
        |
        v
Retrieve Device Tokens
        |
        v
Send Firebase Notifications
        |
        v
Process Delivery Results
        |
        v
Display Success / Failure Information
```

### Topic-Based Notification Workflow

```text
Open Topic Notification Page
        |
        v
Fetch Available Topics
        |
        v
Select Topic
        |
        v
Enter Title and Message
        |
        v
Submit Request
        |
        v
Flask Backend
        |
        v
Create Firebase Topic Message
        |
        v
Send Through Firebase Cloud Messaging
        |
        v
Log Notification Details
        |
        v
Return Response to Frontend
```

### Template Management Workflow

```text
Create Notification
        |
        v
Save Template
        |
        v
Store in MySQL
        |
        v
Fetch Saved Templates
        |
        v
Select Template
        |
        v
Reuse Notification Content
```

---

## Prerequisites

Before running the project, make sure the following are installed and configured:

1. Python 3.
2. MySQL Server.
3. MySQL Workbench (recommended for database management).
4. Firebase project with Firebase Cloud Messaging enabled.
5. Firebase Admin SDK service-account credentials.
6. Git.
7. Postman (optional, for API testing).

You will also need access to a MySQL database containing the tables expected by the application.

---

## Installation and Setup

### Step 1: Clone the Repository

```bash
git clone https://github.com/M-Kavya1505/NotificationManager-NotificationTopics.git
```

Navigate to the project directory:

```bash
cd NotificationManager-NotificationTopics
```

### Step 2: Create a Virtual Environment

```bash
python -m venv venv
```

Activate it.

**Windows:**

```bash
venv\Scripts\activate
```

**Linux / macOS:**

```bash
source venv/bin/activate
```

### Step 3: Install Dependencies

Install the required Python packages:

```bash
pip install -r requirements.txt
```

The application uses Flask, Firebase Admin SDK, SQLAlchemy, Flask-Migrate, Flask-Login, PyMySQL, and MySQL Connector.

The notification controller also imports `pytz`. If it is not already installed, install it using:

```bash
pip install pytz
```

Consider adding `pytz` to `requirements.txt` so that it is installed automatically for future setups.

### Step 4: Configure MySQL

1. Start your MySQL server.
2. Create the database required by the application.
3. Configure the database connection values in `notifier.cfg`.
4. Ensure the database contains the tables expected by the application.

The database configuration includes:

- Host
- Username
- Password
- Database name

The application also uses tables such as `users`, `user_devices`, `Topics`, `TopicsLogs`, and `Uninstalled`.

Make sure the database schema is compatible with the SQLAlchemy models and queries used by the application.

### Step 5: Configure Firebase

1. Open the Firebase Console.
2. Select the Firebase project.
3. Navigate to Project Settings.
4. Open the Service Accounts section.
5. Generate a Firebase Admin SDK service-account private key.
6. Store the downloaded JSON file securely.
7. Configure the correct credential-file path in the application.

The Firebase Admin SDK credentials are required for sending notifications.

Do not upload the actual service-account JSON file to GitHub.

### Step 6: Configure Application Settings

Update `notifier.cfg` with your local configuration.

Example structure:

```ini
[DEFAULT]
secret_key = YOUR_SECRET_KEY
path_to_firebase_sdk = PATH_TO_FIREBASE_SERVICE_ACCOUNT.json
path_to_firebase_app_sdk = PATH_TO_FIREBASE_SERVICE_ACCOUNT.json

[DATABASE]
host = localhost
user = YOUR_MYSQL_USERNAME
password = YOUR_MYSQL_PASSWORD
database = YOUR_DATABASE_NAME
```

Replace the placeholder values with your local configuration.

**Configuration note:** Check `config.py` and `app/__init__.py` to ensure Firebase initialization uses the configured credential path consistently. The current configuration code should be reviewed because `config.py` contains a hard-coded credential path rather than consistently using the configured path.

---

## Running the Application

After completing the configuration, run:

```bash
python run.py
```

The application starts the Flask development server.

The current entry point uses:

```python
app.run(host="0.0.0.0", debug=True)
```

Open the application in your browser using the appropriate host and port shown in the terminal.

For local development, the default Flask port is generally `5000`.

```text
http://127.0.0.1:5000/
```

The application will display the login page if authentication is required.

**Note:** Debug mode is intended only for local development. Do not expose the Flask debug server to the public internet.

---

## Important API Routes

The application exposes several Flask routes.

| Route | Method | Purpose |
|---|---|---|
| `/` | GET | Main application entry point |
| `/login` | GET / POST | User authentication |
| `/logout` | GET | Logout and clear session |
| `/selection` | GET | User selection interface |
| `/option` | GET | Notification options page |
| `/topic` | GET | Topic notification interface |
| `/templatesfetchfromdb` | GET | Retrieve saved templates |
| `/pushtemplatetodb` | POST | Save or update a template |
| `/pushnotificationtodb` | POST | Send notifications to selected users |
| `/notificationsfetchfromdb` | GET | Retrieve notification records |
| `/get_topics` | GET | Retrieve available Firebase topic names |
| `/send_notification` | POST | Send a notification to a Firebase topic |
| `/selecteduser` | GET | Retrieve selected-user information |
| `/test/start` | POST | Start a bulk notification operation |
| `/pushbluboy` | POST | Start notification sending using BluBoy IDs |
| `/pushuserid` | POST | Start notification sending using user IDs |
| `/test/fetch_completed_users` | GET | Fetch bulk-sending progress information |
| `/test/start-sending` | POST | Start notification sending |
| `/test/tracker` | GET | Retrieve user and device counts |
| `/testPush` | POST | Trigger a notification test operation |

The exact request payloads and response formats should be checked in `app/routes.py` before integrating these endpoints with another application.

---

## Firebase Integration

The project uses the Firebase Admin SDK to communicate with Firebase Cloud Messaging.

Two important Firebase messaging approaches are used.

### Multicast Messaging

Multicast messaging is used when notifications need to be sent to multiple individual device registration tokens.

The application retrieves device tokens from the database and constructs a Firebase multicast message.

This is useful for sending notifications to selected users without requiring them to belong to a common Firebase topic.

### Topic Messaging

Topic messaging sends a notification to devices subscribed to a particular Firebase topic.

The application creates a Firebase message containing:

- Notification title.
- Notification body.
- Topic name.

Firebase then handles message delivery to subscribed devices.

### Important Difference

| Device Token Messaging | Topic Messaging |
|---|---|
| Uses individual device registration tokens | Uses a Firebase topic name |
| Suitable for selected users | Suitable for groups of subscribed devices |
| Retrieves tokens from MySQL | Uses Firebase topic subscriptions |
| Supports recipient-specific selection | Sends to all devices subscribed to the topic |

---

## Security Considerations

Since this application handles user information, database credentials, Firebase credentials, and notification delivery, security is important.

### 1. Protect Firebase Credentials

Never commit Firebase service-account JSON files to GitHub.

If a real private key has already been committed, revoke or rotate it through Google Cloud/Firebase and remove the exposed credential from the repository history as appropriate.

### 2. Protect Database Credentials

Do not store real MySQL passwords in publicly accessible configuration files.

Use environment variables or a secure secret-management solution for production deployments.

### 3. Use Secure Password Storage

The current login implementation compares the submitted password directly with the stored password.

For a production application, passwords should be stored using a secure password-hashing algorithm such as Werkzeug's password hashing utilities.

Never store plaintext passwords.

### 4. Disable Debug Mode in Production

The Flask application currently enables debug mode.

For production, disable debug mode and deploy using a production-ready WSGI server.

### 5. Protect Notification Endpoints

Ensure that all routes capable of sending notifications verify that the requesting user is authenticated and authorized.

A notification-sending endpoint should not be publicly accessible.

### 6. Validate User Input

Validate notification titles, messages, recipient identifiers, and topic names before processing requests.

---

## Limitations and Future Improvements

The project provides a foundation for managing Firebase notifications. The following improvements could make it more reliable, secure, and scalable.

### Security Improvements

- Implement password hashing.
- Use environment variables for sensitive configuration.
- Remove hard-coded Firebase credential paths.
- Add authorization checks to all notification-related routes.
- Disable debug mode in production.

### Notification Improvements

- Add scheduled notification delivery.
- Implement retry handling for temporary Firebase failures.
- Add more detailed delivery-status reporting.
- Support notification priority and additional FCM message options.
- Add validation for Firebase topic names.

### Scalability Improvements

- Replace background threads with a dedicated task queue such as Celery or RQ.
- Use Redis or another suitable backend for task management.
- Store notification progress in the database instead of relying on a shared text file.
- Add pagination for large user lists.
- Improve batch processing and error recovery.

### Monitoring Improvements

- Maintain detailed notification logs.
- Track success and failure counts.
- Store failed device tokens for investigation.
- Provide a dashboard for notification history.
- Add filtering and searching for previous notification records.

---

## Learning Outcomes

This project demonstrates practical implementation of:

- Flask application development.
- REST-style backend endpoints.
- MySQL database integration.
- SQLAlchemy ORM and database models.
- Firebase Admin SDK integration.
- Firebase Cloud Messaging.
- Device-token-based push notifications.
- Firebase topic-based messaging.
- Bulk notification processing.
- Background thread execution.
- Frontend and backend communication using JavaScript Fetch API.
- Session-based authentication.
- Notification logging and progress tracking.

---

## Conclusion

The Firebase Notification Manager provides a centralized interface for sending and managing push notifications through Firebase Cloud Messaging.

By combining Flask, MySQL, JavaScript, and Firebase Admin SDK, the application supports both individual user-based notifications and topic-based notifications.

It also includes reusable notification templates, recipient selection, bulk notification processing, and progress tracking.

The project serves as a practical example of integrating a Python web application with Firebase Cloud Messaging to build a notification management system.
