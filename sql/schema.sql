CREATE TABLE IF NOT EXISTS publications (
    id SERIAL PRIMARY KEY,
    dblp_key VARCHAR(255) UNIQUE NOT NULL,
    pub_type VARCHAR(50) NOT NULL,
    title TEXT NOT NULL,
    year INT,
    venue VARCHAR(255)
);

CREATE TABLE IF NOT EXISTS authors (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS publication_authors (
    publication_id INT REFERENCES publications(id) ON DELETE CASCADE,
    author_id INT REFERENCES authors(id) ON DELETE CASCADE,
    author_order INT NOT NULL,
    PRIMARY KEY (publication_id, author_id)
);

CREATE INDEX idx_pub_year ON publications(year);
