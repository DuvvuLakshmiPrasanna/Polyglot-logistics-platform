FROM node:18-alpine

WORKDIR /app

# Install curl (useful for debugging / potential healthchecks) and tini for clean signal handling
RUN apk add --no-cache curl tini

COPY package.json package-lock.json* ./
RUN npm install --omit=dev --no-audit --no-fund

COPY src ./src
COPY events.log ./events.log
COPY retry_queue.json ./retry_queue.json

ENV NODE_ENV=production
EXPOSE 3000

ENTRYPOINT ["/sbin/tini", "--"]
CMD ["node", "src/index.js"]
