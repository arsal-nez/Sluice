FROM node:22-alpine
WORKDIR /app
COPY package.json ./
RUN npm install --no-audit --no-fund
COPY tsconfig.json consumer.ts ./
USER node
CMD ["npx", "tsx", "consumer.ts"]
