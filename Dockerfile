FROM node:18-alpine

WORKDIR /app

# Install curl for the docker healthcheck
RUN apk add --no-cache curl

COPY app/package*.json ./
RUN npm install --production

COPY app/ ./

# Create exports directory
RUN mkdir -p /app/exports

EXPOSE 8080

CMD ["node", "index.js"]