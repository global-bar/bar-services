# bar-services

A real-time WebSocket chat application built with Go, featuring room-based messaging and MongoDB persistence.

## Features

- Real-time WebSocket communication
- Room-based chat system
- Message persistence with MongoDB
- RESTful health check endpoint
- Environment-based configuration
- Docker Compose for local development

## Architecture

This application follows a clean, layered architecture:

- **Transport Layer** (`internal/transport/`): HTTP routing and WebSocket handling
- **Application Layer** (`internal/app/`): Business logic and domain models
- **Infrastructure Layer** (`internal/infra/`): Database and external services
- **Configuration** (`internal/config/`): Centralized config management

## Prerequisites

- Go 1.24 or higher
- Docker and Docker Compose
- Git

## Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `MONGODB_URI` | MongoDB connection string | `mongodb://localhost:27017` |
| `MONGODB_DB` | MongoDB database name | `globalbar` |
| `PORT` | HTTP server port | `8080` |

## Getting Started

### 1. Clone the repository

```bash
git clone <repository-url>
cd bar-services
```

### 2. Set up environment variables

Copy the example environment file and configure as needed:

```bash
cp .env.example .env
```

Edit [.env](.env) if you need to customize any values.

### 3. Start MongoDB

Start the MongoDB container using Docker Compose:

```bash
docker-compose up -d
```

Verify MongoDB is running:

```bash
docker-compose ps
docker-compose logs mongodb
```

### 4. Install Go dependencies

```bash
go mod download
```

### 5. Run the application

```bash
go run cmd/api/main.go
```

You should see:
```
Starting server on port 8080...
```

## API Endpoints

### Health Check

```
GET /healthz
```

Returns server health status.

**Response:**
```json
{
  "ok": true
}
```

### WebSocket Connection

```
WS /ws/rooms/:roomId
```

Connect to a specific chat room via WebSocket.

**URL Parameters:**
- `roomId` - The unique identifier for the chat room

**Message Format (Client → Server):**
```json
{
  "SenderId": "user123",
  "Text": "Hello, world!"
}
```

**Message Format (Server → Clients):**
```json
{
  "RoomID": "room1",
  "SenderID": "user123",
  "Text": "Hello, world!",
  "CreatedAt": "2024-01-10T12:34:56Z"
}
```

## Testing the WebSocket

You can test the WebSocket connection using `wscat`:

```bash
# Install wscat
npm install -g wscat

# Connect to a room
wscat -c ws://localhost:8080/ws/rooms/test-room

# Send a message
{"SenderId":"user1","Text":"Hello from wscat!"}
```

## Development

### Project Structure

```
bar-services/
├── cmd/api/                  # Application entry point
│   └── main.go
├── internal/
│   ├── app/chat/            # Chat business logic
│   │   ├── models.go        # Domain models
│   │   ├── repo.go          # Repository interface
│   │   └── service.go       # Business logic
│   ├── config/              # Configuration management
│   │   └── config.go
│   ├── infra/mongo/         # MongoDB infrastructure
│   │   ├── client.go        # MongoDB client
│   │   └── message_repo.go  # Message repository
│   └── transport/           # HTTP and WebSocket handlers
│       ├── http/
│       │   └── router.go
│       └── ws/
│           ├── handler.go
│           └── hub.go
├── .env.example             # Environment template
├── .env                     # Local environment (not committed)
├── docker-compose.yml       # Docker services
├── go.mod                   # Go module definition
└── README.md
```

### Running Tests

```bash
go test ./...
```

### Building for Production

```bash
go build -o bin/bar-services cmd/api/main.go
./bin/bar-services
```

## Docker Management

### Start MongoDB

```bash
docker-compose up -d
```

### Stop MongoDB

```bash
docker-compose down
```

### Stop and remove volumes (deletes all data)

```bash
docker-compose down -v
```

### View logs

```bash
docker-compose logs -f mongodb
```

### Check container status

```bash
docker-compose ps
```

## Security Notes

- The [.env](.env) file contains sensitive configuration and is **excluded from Git**
- Always use [.env.example](.env.example) as a template for new environments
- For production, use strong MongoDB authentication (not configured in this development setup)
- Consider using Docker secrets or a secrets management service for production deployments

## Troubleshooting

### MongoDB connection fails

```bash
# Check if MongoDB is running
docker-compose ps

# Check MongoDB logs
docker-compose logs mongodb

# Restart MongoDB
docker-compose restart mongodb
```

### Port already in use

If port 8080 is already in use, change the `PORT` variable in [.env](.env):

```env
PORT=3000
```

### Configuration errors

The application validates configuration at startup. If you see config errors:

1. Verify [.env](.env) exists: `ls -la .env`
2. Check all required variables are set in [.env](.env)
3. Ensure PORT is a valid number

## Contributing

1. Create a feature branch
2. Make your changes
3. Test thoroughly
4. Submit a pull request

## License

[Add your license here]
