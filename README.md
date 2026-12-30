# ⚡ PropnexAI Main Server - Webhooks, GraphQL & Campaign Engine

<p align="center">
  <img src="https://img.shields.io/badge/NestJS-E0234E?style=for-the-badge&logo=nestjs&logoColor=white"/>
  <img src="https://img.shields.io/badge/TypeScript-3178C6?style=for-the-badge&logo=typescript&logoColor=white"/>
  <img src="https://img.shields.io/badge/Prisma-2D3748?style=for-the-badge&logo=prisma&logoColor=white"/>
  <img src="https://img.shields.io/badge/Redis-DC382D?style=for-the-badge&logo=redis&logoColor=white"/>
  <img src="https://img.shields.io/badge/GraphQL-E10098?style=for-the-badge&logo=graphql&logoColor=white"/>
  <img src="https://img.shields.io/badge/License-MIT-brightgreen?style=for-the-badge"/>
</p>

<p align="center">
  <strong>PropnexAI Main Server</strong> is the core orchestration backend powering GraphQL Yoga & REST APIs, BullMQ asynchronous campaign workers, telephony webhooks, concurrent channel gating, and Google integrations for the Voice AI ecosystem.
</p>

---

## ✨ Features

- **Campaign Execution & BullMQ Queues:** High-throughput outbound dialer workers with Redis-backed channel gating, retry policies, and real-time force-stop controls.
- **GraphQL & REST Hybrid API:** Strongly typed tenant APIs with Prisma ORM, DataLoader batching, WebSockets (Socket.IO), and Swagger documentation.
- **Environment-Driven Integrations:** All telephony PBX endpoints, webhook callbacks, OAuth redirect URIs, and notification hooks are read exclusively from environment variables — zero hardcoded URLs or credentials.
- **Google Workspace & Clerk Auth:** Integrated Google OAuth (Sheets, Drive, Calendar) plus Clerk authorized-party origin validation.
- **Production Container Ready:** Ships with `Dockerfile`, `.dockerignore`, PM2 `ecosystem.config.cjs`, and load-testing utilities.

---

## 📥 Environment Setup

Create a `.env` file in the project root and configure your values before starting (never commit `.env*` files):

Key variable groups:
- **Database & Redis:** `DATABASE_URL`, `REDIS_ENABLED`, `REDIS_URL`
- **Origins & Server:** `PORT`, `MAIN_SERVER_URL`, `MAIN_WEBSITE_URL`, `NEXT_PUBLIC_APP_URL`
- **Auth & Webhooks:** `JWT_SECRET`, `CLERK_*`, `GOOGLE_SCRIPT_WEBHOOK_URL`
- **Telephony:** `BONVOICE_BASE_URL`, `BONVOICE_WEBHOOK_URL`, `OBD_BASE_URL`, `OBD_API_KEY`, `OBD_WEBHOOK_SECRET`
- **Google OAuth:** `GOOGLE_CLIENT_ID`, `GOOGLE_CLIENT_SECRET`, `GOOGLE_OAUTH_REDIRECT_URI`

---

## 💻 How to Build & Run (For Developers)

Before you begin, ensure you have **Node.js (v18+)**, **Redis**, and **npm** installed.

### Step 1 — Clone the Repository
```bash
git clone https://github.com/HelloWorld-Farhan/Propnexai-mainServer.git
cd Propnexai-mainServer
```

### Step 2 — Install Dependencies & Generate Prisma Client
```bash
npm install
npm run db:generate
```

### Step 3 — Run Locally (Development)
```bash
npm run start:dev
```

### Step 4 — Build for Production
```bash
npm run build
npm run start:prod
```

### Step 5 — Run Tests
```bash
npm test
```

---

## 👨‍💻 Author

**Farhan Khalid**  
📧 farhankhalid17968@gmail.com  
🔗 [LinkedIn](https://www.linkedin.com/in/farhan-khalid-117514259/)  
🐙 [GitHub](https://github.com/HelloWorld-Farhan)  

---

## 📄 License

```text
MIT License

Copyright (c) 2026 Farhan Khalid

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is furnished
to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.
```

---

## 🌟 Support

If you found this project helpful, please consider giving it a ⭐ on GitHub!

<p align="center">Made with ❤️ in India</p>
