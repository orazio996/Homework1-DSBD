USE user_db;

CREATE TABLE users (

    id INT AUTO_INCREMENT UNIQUE,

    email VARCHAR(255) PRIMARY KEY NOT NULL,
    password_hash VARCHAR(255) NOT NULL, 

    first_name VARCHAR(100),
    last_name VARCHAR(100),

    registration_date TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE requests (
    
    req_id VARCHAR(255) PRIMARY KEY, 
    req_type VARCHAR(50) NOT NULL, -- insert, delete ecc...
    req_target INT, -- user_id
    req_response JSON NOT NULL, 
    req_status VARCHAR(20) NOT NULL DEFAULT 'SUCCESS',
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMP
);
