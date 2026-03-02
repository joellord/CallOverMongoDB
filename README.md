# CallOverMongoDB

CallOverMongoDB is a videoconferencing application that uses MongoDB as its backend. 

See it live: https://lobster-app-sgeu7.ondigitalocean.app/

It allows users to create and join video calls, and it uses MongoDB Change Streams to show the call media to the users in real-time. It uses a TTL index to automatically delete call media after a certain period of time (60 sec), ensuring that the database does not grow indefinitely.

This application is built using Node.js and Express for the server, MongoDB for the database, and Socket.IO for real-time communication between the server and clients. The frontend is built using HTML, CSS, and JavaScript.

## Disclaimer

This application is _NOT_ secure and should not be used in production environments. It is intended for educational purposes only to demonstrate the use of MongoDB Change Streams and TTL indexes in a videoconferencing application. Do not use this application with sensitive data or in a production environment without proper security measures in place.