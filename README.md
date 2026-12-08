# Ecommerce-WebFlux — Plataforma Reactiva de Domicilios y Gestión Gastronómica

Backend **100 % reactivo y no bloqueante** construido sobre **Spring WebFlux (Netty)**, **Java 25 LTS** y el [**Scaffold de Clean Architecture de Bancolombia (`v5.5.1`)**](https://bancolombia.github.io/scaffold-clean-architecture/docs/intro), diseñado para maximizar el throughput y reducir la latencia bajo alta concurrencia sin bloqueos de hilos.

> **Caso de implementación real:** Esta arquitectura fue diseñada e implementada para operar el canal digital, la cocina en tiempo real, la contabilidad operativa y la atención automatizada de domicilios de **Chow Yinn**, restaurante de cocina fusión chino-colombiana.

---

## Características Principales

* **Arquitectura Limpia Estricta (Bancolombia `co.com.bancolombia.cleanArchitecture`):**
  * `domain/model` y `domain/usecase` 100 % libres de dependencias de frameworks, con aritmética financiera exacta (`BigDecimal`) y flujos reactivos (`Mono` / `Flux`).
* **Persistencia y Caché No Bloqueantes:**
  * **PostgreSQL + Spring Data R2DBC** (`r2dbc-postgresql` + `r2dbc-pool`) con transacciones reactivas (`TransactionalOperator`) y agregaciones SQL directas para reportes (cero `findAll()` en memoria).
  * **Redis Reactivo** para caché del catálogo activo (`< 2 ms`) y memoria conversacional con TTL de sesiones de WhatsApp.
* **Arquitectura Orientada a Eventos (EDA) y Cocina en Vivo:**
  * **RabbitMQ + Reactive Commons (`CloudEvents`)** para desacoplar eventos de pedidos y mensajería entrante.
  * **Server-Sent Events (`GET /api/cocina/pedidos/stream`)** para empujar nuevos pedidos y cambios de estado (`PREPARANDO → LISTO_DESPACHO → EN_CAMINO → ENTREGADO`) en tiempo real sin polling HTTP.
* **Flujo de Domicilios Contraentrega (Sin Pasarelas Externas):**
  * Soporte para `EFECTIVO` (con cálculo automático de cambio exacto a entregar por el domiciliario), `NEQUI`, `DAVIPLATA` y `TRANSFERENCIA`, más interruptor de **disponibilidad en 1 clic** por plato (`PATCH /api/producto/{id}/disponibilidad`).
* **Contabilidad Operativa Sin Fricción:**
  * Registro ágil de gastos macro (`COMPRA_INSUMOS`, `GAS_SERVICIOS`, `DOMICILIOS`, `NOMINA`, `EMPAQUES`, `MERMA_DESPERDICIO`, `OTROS`) y cálculo SQL en tiempo real de ingresos, IVA y utilidad neta estimada, sin imponer conteo de kárdex por gramo al personal de cocina.
* **Agente de Domicilios por Webhook de WhatsApp + Google Gemini:**
  * Endpoint oficial `/api/webhooks/whatsapp` con validación criptográfica `HMAC-SHA256` (`X-Hub-Signature-256`), encolamiento inmediato en RabbitMQ y consumo reactivo de **Google Gemini** + **Meta Graph API** mediante `WebClient` (controlado por `APP_AGENT_ENABLED`).
  * Ver guía completa de conexión en [`docs/TUTORIAL_WEBHOOK_WHATSAPP_GEMINI.md`](docs/TUTORIAL_WEBHOOK_WHATSAPP_GEMINI.md).

---

## Estructura Multi-Módulo

```text
Ecommerce-WebFlux/
├── applications/
│   └── app-service/                     # Ensamblaje Spring Boot 4 / WebFlux, configuración 12-Factor y migración SQL
├── domain/
│   ├── model/                           # Entidades de dominio inmutables y Puertos (Gateways reactivos)
│   └── usecase/                         # Casos de uso puros (Auth, Catálogo, Pedidos, Cocina, Contabilidad, Agente IA)
├── infrastructure/
│   ├── entry-points/
│   │   ├── reactive-web/                # RouterRest funcional, SSE Cocina, Webhook WhatsApp, Seguridad JWT/OAuth2 y Rate Limit
│   │   └── async-event-handler/         # Consumidores reactivos RabbitMQ (Reactive Commons)
│   └── driven-adapters/
│       ├── r2dbc-postgresql/            # Repositorios reactivos PostgreSQL R2DBC y consultas analíticas SQL
│       ├── redis/                       # Caché reactiva del menú y sesiones conversacionales
│       ├── async-event-bus/             # Publicador CloudEvents en RabbitMQ y Sink multicast SSE
│       └── rest-consumer/               # Clientes WebClient no bloqueantes (Gemini, WhatsApp Graph API y Storage)
└── docker-compose.yml                   # PostgreSQL 17 + RabbitMQ 4 Management + Redis 7
```

---

## Ejecución Local Rápida

### 1. Levantar infraestructura base (PostgreSQL, RabbitMQ y Redis)
```bash
docker compose up -d
```

### 2. Validar arquitectura limpia y ejecutar pruebas
```bash
./gradlew validateStructure test
```

### 3. Iniciar el servidor reactivo (Netty `:8080`)
```bash
export APP_BOOTSTRAP_ADMIN_EMAIL="admin@ejemplo.com"
export APP_BOOTSTRAP_ADMIN_PASSWORD="DefineUnPasswordSeguroAqui"
./gradlew :app-service:bootRun
```

---

## Seguridad y Estrategia de Doble Repositorio (`prod` Privado + `cv` Público)

Este proyecto sigue los principios **12-Factor App**:
* Ninguna credencial, llave privada (`credentials.json`), IP interna ni usuario administrador por defecto está escrito en el código fuente.
* Toda configuración sensible se inyecta mediante variables de entorno (`DB_*`, `RABBITMQ_*`, `REDIS_*`, `JWT_SECRET`, `CORS_ALLOWED_ORIGINS`, `GEMINI_API_KEY`, `WHATSAPP_*`).
* Consulta la sección 4 de [`docs/TUTORIAL_WEBHOOK_WHATSAPP_GEMINI.md`](docs/TUTORIAL_WEBHOOK_WHATSAPP_GEMINI.md) para gestionar los remotos `prod` (privado) y `cv` (público).
