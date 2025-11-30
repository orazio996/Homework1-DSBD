USE user_db;

CREATE TABLE users (

    id INT AUTO_INCREMENT UNIQUE,

    email VARCHAR(255) PRIMARY KEY NOT NULL,
    password VARCHAR(255) NOT NULL, 

    first_name VARCHAR(100),
    last_name VARCHAR(100),

    registration_date TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE requests (
    
    req_id VARCHAR(255) PRIMARY KEY, 
    req_type VARCHAR(50) NOT NULL, -- insert, delete ecc...
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMP
);

SET GLOBAL event_scheduler = ON;

CREATE EVENT IF NOT EXISTS cleanup_requests
ON SCHEDULE EVERY 1 DAY
STARTS CURRENT_TIMESTAMP + INTERVAL 1 HOUR 
DO
  BEGIN
    DELETE FROM requests WHERE expires_at < NOW();
  END;
