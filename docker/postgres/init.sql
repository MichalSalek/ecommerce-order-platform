-- One database per service: a service can only reach its own data, and the others only through
-- its events or its API.
CREATE DATABASE orders;
CREATE DATABASE inventory;
CREATE DATABASE payments;
