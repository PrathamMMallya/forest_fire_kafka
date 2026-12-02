FROM node:18-alpine AS builder
WORKDIR /app
ARG VITE_API_URL
ENV VITE_API_URL=${VITE_API_URL}
ARG VITE_AGENT_URL=/agent
ENV VITE_AGENT_URL=${VITE_AGENT_URL}
COPY package.json package.json
RUN npm install
COPY . .
# ensure Vite build picks up API URLs
RUN echo "VITE_API_URL=${VITE_API_URL}" > .env && echo "VITE_AGENT_URL=${VITE_AGENT_URL}" >> .env
RUN npm run build

FROM nginx:alpine
COPY --from=builder /app/dist /usr/share/nginx/html
COPY nginx.conf /etc/nginx/conf.d/default.conf
EXPOSE 80
CMD ["nginx","-g","daemon off;"]