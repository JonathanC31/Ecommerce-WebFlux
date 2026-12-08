-- ============================================================================
-- Ecommerce-WebFlux - Esquema Relacional PostgreSQL (100% R2DBC, sin Inventario/Recetas)
-- ============================================================================

CREATE TABLE IF NOT EXISTS roles (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(40) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS users (
    id BIGSERIAL PRIMARY KEY,
    nombre VARCHAR(150) NOT NULL,
    email VARCHAR(180) NOT NULL UNIQUE,
    password VARCHAR(255) NOT NULL,
    telefono VARCHAR(40),
    direccion_envio VARCHAR(255),
    preferencias TEXT,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS users_roles (
    user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role_id BIGINT NOT NULL REFERENCES roles(id) ON DELETE CASCADE,
    PRIMARY KEY (user_id, role_id)
);

CREATE TABLE IF NOT EXISTS productos (
    id BIGSERIAL PRIMARY KEY,
    nombre VARCHAR(180) NOT NULL,
    categoria VARCHAR(100) NOT NULL,
    precio_unitario NUMERIC(12, 2) NOT NULL CHECK (precio_unitario > 0),
    imagen_url TEXT,
    disponible BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE INDEX IF NOT EXISTS idx_productos_categoria_disp ON productos (categoria, disponible);

CREATE TABLE IF NOT EXISTS pedidos (
    id BIGSERIAL PRIMARY KEY,
    fecha TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    cliente_nombre VARCHAR(150) NOT NULL,
    cliente_email VARCHAR(180),
    cliente_telefono VARCHAR(40),
    cliente_direccion VARCHAR(255),
    barrio_entrega VARCHAR(120),
    descripcion_ubicacion VARCHAR(255),
    indicaciones_entrega VARCHAR(500),
    subtotal NUMERIC(12, 2) NOT NULL,
    iva NUMERIC(12, 2) NOT NULL,
    total NUMERIC(12, 2) NOT NULL,
    metodo_pago VARCHAR(40) NOT NULL,
    monto_recibido NUMERIC(12, 2),
    cambio_entregar NUMERIC(12, 2) NOT NULL DEFAULT 0,
    estado VARCHAR(40) NOT NULL,
    origen_canal VARCHAR(30) NOT NULL DEFAULT 'WEB'
);

CREATE INDEX IF NOT EXISTS idx_pedidos_estado_fecha ON pedidos (estado, fecha);
CREATE INDEX IF NOT EXISTS idx_pedidos_fecha ON pedidos (fecha DESC);
CREATE INDEX IF NOT EXISTS idx_pedidos_telefono ON pedidos (cliente_telefono, fecha DESC);

CREATE TABLE IF NOT EXISTS detalles_pedido (
    id BIGSERIAL PRIMARY KEY,
    pedido_id BIGINT NOT NULL REFERENCES pedidos(id) ON DELETE CASCADE,
    producto_id BIGINT REFERENCES productos(id) ON DELETE SET NULL,
    nombre_producto VARCHAR(180) NOT NULL,
    precio_unitario NUMERIC(12, 2) NOT NULL,
    cantidad INTEGER NOT NULL CHECK (cantidad > 0),
    subtotal NUMERIC(12, 2) NOT NULL,
    especificaciones VARCHAR(500)
);

CREATE INDEX IF NOT EXISTS idx_detalles_pedido_id ON detalles_pedido (pedido_id);

CREATE TABLE IF NOT EXISTS facturas (
    id BIGSERIAL PRIMARY KEY,
    pedido_id BIGINT NOT NULL UNIQUE REFERENCES pedidos(id) ON DELETE CASCADE,
    numero_factura VARCHAR(40) NOT NULL UNIQUE,
    fecha_emision TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    subtotal NUMERIC(12, 2) NOT NULL,
    iva NUMERIC(12, 2) NOT NULL,
    total NUMERIC(12, 2) NOT NULL,
    estado VARCHAR(40) NOT NULL DEFAULT 'PAGADA'
);

CREATE INDEX IF NOT EXISTS idx_facturas_fecha_emision ON facturas (fecha_emision DESC);

CREATE TABLE IF NOT EXISTS egresos (
    id BIGSERIAL PRIMARY KEY,
    descripcion VARCHAR(255) NOT NULL,
    monto NUMERIC(12, 2) NOT NULL CHECK (monto > 0),
    fecha TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    categoria VARCHAR(60) NOT NULL DEFAULT 'COMPRA_INSUMOS',
    referencia_id BIGINT
);

CREATE INDEX IF NOT EXISTS idx_egresos_fecha ON egresos (fecha DESC);
