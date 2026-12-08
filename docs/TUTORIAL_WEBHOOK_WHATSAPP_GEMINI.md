# Tutorial Paso a Paso: Conexión del Webhook de WhatsApp + Google Gemini + Estrategia de Doble Repositorio

Esta guía explica cómo conectar el **Agente de Domicilios** de `Ecommerce-WebFlux` con **WhatsApp Business Cloud API (Meta)** y **Google Gemini**, además del flujo de trabajo recomendado para manejar tus **dos repositorios de GitHub** (uno **Privado de Producción** y otro **Público para tu CV/Portafolio**).

---

## Parte 1: Cómo funciona el flujo del Webhook en `Ecommerce-WebFlux`

```
Cliente en WhatsApp ──► Servidores de Meta ──(POST /api/webhooks/whatsapp)──► Ecommerce-WebFlux (Netty)
                                                                                     │
                                                       1. Valida firma X-Hub-Signature-256
                                                       2. Responde 200 OK en < 10 ms
                                                       3. Publica evento en RabbitMQ
                                                                                     ▼
Cliente en WhatsApp ◄── API Graph de Meta ◄──(WebClient Reactivo)── AtenderDomicilioAgenteUseCase
                                                                         │           │
                                                                    Redis (Sesión)  Gemini API + PostgreSQL R2DBC
```

El backend expone dos rutas en `/api/webhooks/whatsapp`:
1. **`GET /api/webhooks/whatsapp`**: Solo la usa Meta **una vez** cuando guardas la URL en el panel de desarrolladores para comprobar que el servidor es tuyo (`hub.verify_token`).
2. **`POST /api/webhooks/whatsapp`**: Meta envía aquí cada mensaje que un cliente escribe al WhatsApp del restaurante.

> **Nota importante sobre el número telefónico de tus papás:**
> En WhatsApp Cloud API, si registras un número desde cero como número de API pura, deja de abrirse en la app normal de WhatsApp del celular (salvo que uses la función **WhatsApp Business App Coexistence / Embedded Signup** de Meta Business).
> **Recomendación:** Haz todas las pruebas primero con el **Número de Prueba Gratuito** que te regala Meta en el panel, o con una SIM prepago nueva exclusiva para el Agente de Domicilios antes de migrar la línea principal del restaurante.

---

## Parte 2: Configurar Meta for Developers (WhatsApp Cloud API)

### Paso 1: Crear la App en Meta
1. Entra a [https://developers.facebook.com/](https://developers.facebook.com/) e inicia sesión.
2. Haz clic en **Mis Apps** → **Crear App**.
3. En caso de uso selecciona **Otro** → Tipo de app: **Empresa (Business)**.
4. Ponle un nombre (ej. `ChowYinn Domicilios`) y asóciala a tu portafolio comercial (*Meta Business Portfolio*).
5. En la lista de productos busca **WhatsApp** y haz clic en **Configurar**.

### Paso 2: Obtener `WHATSAPP_PHONE_NUMBER_ID` y el `WHATSAPP_APP_SECRET`
1. En el menú izquierdo ve a **WhatsApp → Configuración de la API (API Setup)**.
2. Verás un **Número de teléfono de prueba (Test Number)** gratuito. Copia el valor **Identificador de número de teléfono (`Phone number ID`)** → ese será tu variable `WHATSAPP_PHONE_NUMBER_ID`.
3. En la misma pantalla, en el campo **"Para (To)"**, agrega tu número personal de celular (Meta te enviará un código por WhatsApp para autorizarte a recibir mensajes en modo sandbox).
4. Ve a **Configuración de la App → Básica** en el menú izquierdo y copia la **Clave secreta de la app (`App Secret`)** → esa será tu variable `WHATSAPP_APP_SECRET` (nuestro backend la usa para verificar criptográficamente con `HMAC-SHA256` que los mensajes vienen realmente de Meta y no de un atacante).

### Paso 3: Generar un Token Permanente (`WHATSAPP_ACCESS_TOKEN`)
> El token que aparece en *Configuración de la API* dura solo **24 horas**. Para producción crea un **Usuario del Sistema**:
1. Ve a [https://business.facebook.com/settings](https://business.facebook.com/settings) (**Configuración del negocio**).
2. En el menú izquierdo ve a **Usuarios → Usuarios del sistema** → **Agregar**.
3. Nómbralo `bot-domicilios-backend` con rol **Administrador**.
4. Haz clic en **Asignar activos**:
   - En **Apps**, selecciona tu app `ChowYinn Domicilios` con control total.
   - En **Cuentas de WhatsApp**, selecciona la cuenta del restaurante con permiso de mensajería.
5. Haz clic en **Generar nuevo token**, selecciona tu App, caducidad **Nunca**, y marca los permisos:
   - `whatsapp_business_messaging`
   - `whatsapp_business_management`
6. Copia el token generado y guárdalo fuera del repositorio → ese será tu `WHATSAPP_ACCESS_TOKEN`.

### Paso 4: Exponer tu Backend por HTTPS y Conectar el Webhook
Meta exige que la URL del webhook sea **HTTPS pública con certificado válido**:
- **En producción:** Ya cuentas con Cloudflare Tunnel hacia tu dominio (ej. `https://api.tudominio.com/api/webhooks/whatsapp`).
- **En pruebas locales:** Puedes levantar un túnel temporal con Cloudflare:
  ```bash
  cloudflared tunnel --url http://localhost:8080
  ```
  Cloudflare te dará una URL tipo `https://xxxx-xxxx.trycloudflare.com`.

Ahora conéctalo en Meta:
1. Define en tus variables de entorno del backend una frase secreta inventada por ti para `WHATSAPP_VERIFY_TOKEN` (por ejemplo, una cadena aleatoria larga como `cy_wh_verify_9f8a7b6c5d4e`) y arranca `Ecommerce-WebFlux`.
2. En el panel de Meta ve a **WhatsApp → Configuración (Configuration)**.
3. En la sección **Webhook**, haz clic en **Editar**:
   - **URL de devolución de llamada (Callback URL):** `https://TU_DOMINIO_O_TUNEL/api/webhooks/whatsapp`
   - **Token de verificación (Verify token):** escribe exactamente el mismo valor que pusiste en `WHATSAPP_VERIFY_TOKEN`.
4. Haz clic en **Verificar y guardar** (Meta hará un `GET` a tu WebFlux y quedará validado al instante).
5. Justo debajo, en **Campos del webhook (Webhook fields)**, busca **`messages`** y activa la casilla **Suscribir (Subscribe)**. ¡Sin este paso Meta no enviará los mensajes entrantes!

---

## Parte 3: Obtener la Llave de Google Gemini (`GEMINI_API_KEY`)

1. Entra a **Google AI Studio**: [https://aistudio.google.com/apikey](https://aistudio.google.com/apikey).
2. Haz clic en **Create API key**.
   - **Mientras no actives facturación:** Puedes usar la capa gratuita (*Free Tier*) con el modelo `gemini-2.5-flash` para todas tus pruebas de desarrollo.
   - **Cuando pases a producción con clientes reales:** En la misma pantalla de AI Studio haz clic en *Set up Billing* (Pay-as-you-go en Google Cloud). El costo de `gemini-2.5-flash` para conversaciones cortas de domicilios es de fracciones de centavo de dólar por cientos de pedidos, y evita límites de peticiones por minuto en horas pico (viernes/sábado en la noche).
3. Configura en el servidor las variables:
   ```bash
   export APP_AGENT_ENABLED=true
   export GEMINI_API_KEY="AIzaSy..."
   export GEMINI_MODEL="gemini-2.5-flash"
   export WHATSAPP_VERIFY_TOKEN="tu_token_verificacion"
   export WHATSAPP_ACCESS_TOKEN="EAAG..."
   export WHATSAPP_PHONE_NUMBER_ID="123456789012345"
   export WHATSAPP_APP_SECRET="abcdef123456..."
   ```
   *(Mientras `APP_AGENT_ENABLED=false`, todo el resto del restaurante —catálogo, pedidos web contraentrega, cocina SSE y contabilidad— funciona normalmente sin exigir llaves de Gemini ni WhatsApp).*

---

## Parte 4: Cómo Manejar tus Dos Repositorios (Privado Producción + Público CV)

Elegir dos repositorios es la estrategia más limpia y profesional. Así se configura en Git sin duplicar carpetas:

### 1. Configurar ambos remotos en tu carpeta `Ecommerce-WebFlux`
Crea en GitHub:
- `tu-usuario/chowyinn-prod` (**Privado** — conectado a tu servidor de producción)
- `tu-usuario/Ecommerce-WebFlux` (**Público** — vitrina limpia para tu CV / LinkedIn)

En tu terminal local registra ambos remotos:
```bash
git remote add prod git@github.com:TU_USUARIO/chowyinn-prod.git
git remote add cv git@github.com:TU_USUARIO/Ecommerce-WebFlux.git
```

### 2. Reglas de oro entre `prod` y `cv`
1. **El código Java/Gradle es 100 % idéntico en ambos**, porque toda configuración sensible (contraseñas de PostgreSQL, RabbitMQ, JWT, CORS del dominio real, llaves de GCP, WhatsApp y Gemini) vive únicamente en **variables de entorno del servidor** y jamás en archivos versionados.
2. Si en producción tienes scripts específicos de servidor (por ejemplo túneles `cloudflared`, reglas de firewall del local o backups con rutas internas), mantenlos en una rama `deploy/production` que **solo empujes al remoto privado `prod`**:
   ```bash
   # Subir avances de arquitectura limpia a tu portafolio público (CV)
   git push cv main

   # Subir rama de despliegue a tu repositorio privado de producción
   git push prod deploy/production
   ```
3. Antes de hacer `git push cv`, verifica siempre con `git status` y `git log -p -n 1` que ningún archivo contenga teléfonos personales, IPs de la red local ni tokens.
