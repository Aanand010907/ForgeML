FROM node:24-bookworm-slim
WORKDIR /app
RUN mkdir /data && chown node:node /data
COPY package.json ./
RUN npm install --omit=dev
COPY *.js *.sql dashboard.html python_recipe.py ./
USER node
EXPOSE 8787
CMD ["node", "server.js"]
