FROM node:18-alpine

WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .

EXPOSE 9991
CMD ["npm", "run", "dev", "--", "--host", "0.0.0.0", "--port", "9991", "--strictPort"]
