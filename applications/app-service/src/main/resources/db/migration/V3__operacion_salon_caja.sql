-- ============================================================================
-- V3: Operación de Salón (12 Mesas), Caja y Turnos, Roles Staff sin @,
--     Horario Laboral (08:00-23:00), Vueltas por Pedido y Anulaciones.
--     100% Idempotente (seguro ante re-ejecución en cada arranque R2DBC).
-- ============================================================================

-- 1. Usuarios: permitir staff con username sin @ y control de sesiones (token_version)
ALTER TABLE users ALTER COLUMN email DROP NOT NULL;
ALTER TABLE users ADD COLUMN IF NOT EXISTS username VARCHAR(60);
ALTER TABLE users ADD COLUMN IF NOT EXISTS token_version INTEGER NOT NULL DEFAULT 0;

CREATE UNIQUE INDEX IF NOT EXISTS idx_users_username_lower
    ON users (LOWER(username))
    WHERE username IS NOT NULL;

-- Semilla idempotente de todos los roles del sistema
INSERT INTO roles (name) VALUES
    ('ADMIN'),
    ('USER'),
    ('COCINA'),
    ('CAJA'),
    ('MESERO'),
    ('DOMICILIARIO')
ON CONFLICT (name) DO NOTHING;

-- 2. Configuración operativa (horario laboral por defecto 08:00 - 23:00)
CREATE TABLE IF NOT EXISTS configuracion (
    clave VARCHAR(80) PRIMARY KEY,
    valor VARCHAR(255) NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO configuracion (clave, valor) VALUES
    ('horario_staff_inicio', '08:00'),
    ('horario_staff_fin', '23:00')
ON CONFLICT (clave) DO NOTHING;

-- 3. Mesas del salón (12 mesas precargadas en cuadrícula 4x3, editables por ADMIN y listas para Salón 3D)
CREATE TABLE IF NOT EXISTS mesas_salon (
    id BIGSERIAL PRIMARY KEY,
    numero INTEGER NOT NULL UNIQUE,
    nombre VARCHAR(60) NOT NULL,
    capacidad INTEGER NOT NULL DEFAULT 4,
    pos_x DOUBLE PRECISION NOT NULL DEFAULT 0,
    pos_z DOUBLE PRECISION NOT NULL DEFAULT 0,
    rotacion DOUBLE PRECISION NOT NULL DEFAULT 0,
    activa BOOLEAN NOT NULL DEFAULT TRUE
);

INSERT INTO mesas_salon (numero, nombre, capacidad, pos_x, pos_z, rotacion, activa) VALUES
    (1,  'Mesa 1',  4, -4.5, -3.0, 0, TRUE),
    (2,  'Mesa 2',  4, -1.5, -3.0, 0, TRUE),
    (3,  'Mesa 3',  4,  1.5, -3.0, 0, TRUE),
    (4,  'Mesa 4',  4,  4.5, -3.0, 0, TRUE),
    (5,  'Mesa 5',  4, -4.5,  0.0, 0, TRUE),
    (6,  'Mesa 6',  4, -1.5,  0.0, 0, TRUE),
    (7,  'Mesa 7',  4,  1.5,  0.0, 0, TRUE),
    (8,  'Mesa 8',  4,  4.5,  0.0, 0, TRUE),
    (9,  'Mesa 9',  4, -4.5,  3.0, 0, TRUE),
    (10, 'Mesa 10', 4, -1.5,  3.0, 0, TRUE),
    (11, 'Mesa 11', 6,  1.5,  3.0, 0, TRUE),
    (12, 'Mesa 12', 6,  4.5,  3.0, 0, TRUE)
ON CONFLICT (numero) DO NOTHING;

-- 4. Turnos diarios de Caja (índice único parcial garantiza máximo 1 caja abierta a la vez)
CREATE TABLE IF NOT EXISTS turnos_caja (
    id BIGSERIAL PRIMARY KEY,
    usuario_apertura_id BIGINT REFERENCES users(id) ON DELETE SET NULL,
    usuario_apertura_nombre VARCHAR(150),
    usuario_cierre_id BIGINT REFERENCES users(id) ON DELETE SET NULL,
    usuario_cierre_nombre VARCHAR(150),
    fecha_apertura TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    fecha_cierre TIMESTAMP,
    estado VARCHAR(20) NOT NULL DEFAULT 'ABIERTA',
    base_inicial NUMERIC(12, 2) NOT NULL DEFAULT 0,
    total_ventas_efectivo NUMERIC(12, 2) NOT NULL DEFAULT 0,
    total_ventas_domicilio_efectivo NUMERIC(12, 2) NOT NULL DEFAULT 0,
    total_ventas_digital NUMERIC(12, 2) NOT NULL DEFAULT 0,
    total_egresos_efectivo NUMERIC(12, 2) NOT NULL DEFAULT 0,
    total_reversos_efectivo NUMERIC(12, 2) NOT NULL DEFAULT 0,
    efectivo_esperado NUMERIC(12, 2) NOT NULL DEFAULT 0,
    efectivo_contado NUMERIC(12, 2),
    diferencia NUMERIC(12, 2),
    cantidad_pedidos INTEGER NOT NULL DEFAULT 0,
    observaciones TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_turnos_caja_unica_abierta
    ON turnos_caja (estado)
    WHERE estado = 'ABIERTA';

CREATE INDEX IF NOT EXISTS idx_turnos_caja_fecha_apertura
    ON turnos_caja (fecha_apertura DESC);

-- 5. Evolución de pedidos para soportar MESA, PARA_LLEVAR y DOMICILIO + rondas y trazabilidad
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS tipo_servicio VARCHAR(25) NOT NULL DEFAULT 'DOMICILIO';
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS numero_mesa INTEGER;
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS mesero_id BIGINT REFERENCES users(id) ON DELETE SET NULL;
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS mesero_nombre VARCHAR(150);
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS turno_caja_id BIGINT REFERENCES turnos_caja(id) ON DELETE SET NULL;
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS vueltas_entregadas BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS ronda_actual INTEGER NOT NULL DEFAULT 1;
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS en_espera_at TIMESTAMP;
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS en_camino_at TIMESTAMP;
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS entregado_at TIMESTAMP;
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS mesa_atendida_at TIMESTAMP;
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS pagado_at TIMESTAMP;
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS entregado_por_id BIGINT REFERENCES users(id) ON DELETE SET NULL;
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS entregado_por_nombre VARCHAR(150);
ALTER TABLE pedidos ADD COLUMN IF NOT EXISTS motivo_cancelacion VARCHAR(255);

CREATE INDEX IF NOT EXISTS idx_pedidos_tipo_estado ON pedidos (tipo_servicio, estado);
CREATE INDEX IF NOT EXISTS idx_pedidos_turno_caja ON pedidos (turno_caja_id);
CREATE INDEX IF NOT EXISTS idx_pedidos_numero_mesa ON pedidos (numero_mesa) WHERE numero_mesa IS NOT NULL;

-- 6. Evolución de detalles_pedido (rondas para resaltar nuevos ítems en Cocina)
ALTER TABLE detalles_pedido ADD COLUMN IF NOT EXISTS ronda INTEGER NOT NULL DEFAULT 1;
ALTER TABLE detalles_pedido ADD COLUMN IF NOT EXISTS agregado_por_id BIGINT REFERENCES users(id) ON DELETE SET NULL;
ALTER TABLE detalles_pedido ADD COLUMN IF NOT EXISTS agregado_por_nombre VARCHAR(150);

-- 7. Evolución de facturas (pago independiente de la entrega: PENDIENTE_PAGO / PAGADA / ANULADA)
ALTER TABLE facturas ADD COLUMN IF NOT EXISTS metodo_pago_real VARCHAR(40);
ALTER TABLE facturas ADD COLUMN IF NOT EXISTS monto_recibido NUMERIC(12, 2);
ALTER TABLE facturas ADD COLUMN IF NOT EXISTS cambio NUMERIC(12, 2) NOT NULL DEFAULT 0;
ALTER TABLE facturas ADD COLUMN IF NOT EXISTS confirmado_por VARCHAR(150);

-- 8. Evolución de egresos y movimientos de caja (vueltas en la calle y reversos de anulación)
ALTER TABLE egresos ADD COLUMN IF NOT EXISTS turno_caja_id BIGINT REFERENCES turnos_caja(id) ON DELETE SET NULL;
ALTER TABLE egresos ADD COLUMN IF NOT EXISTS pagado_con_caja BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE egresos ADD COLUMN IF NOT EXISTS tipo VARCHAR(40) NOT NULL DEFAULT 'GASTO';

CREATE TABLE IF NOT EXISTS movimientos_caja (
    id BIGSERIAL PRIMARY KEY,
    turno_caja_id BIGINT REFERENCES turnos_caja(id) ON DELETE CASCADE,
    pedido_id BIGINT REFERENCES pedidos(id) ON DELETE SET NULL,
    tipo VARCHAR(40) NOT NULL,
    monto NUMERIC(12, 2) NOT NULL,
    descripcion VARCHAR(255),
    fecha TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_movimientos_caja_turno
    ON movimientos_caja (turno_caja_id, fecha DESC);

-- 9. Solicitudes de anulación enviadas por meseros para autorización en Caja
CREATE TABLE IF NOT EXISTS solicitudes_anulacion (
    id BIGSERIAL PRIMARY KEY,
    pedido_id BIGINT NOT NULL REFERENCES pedidos(id) ON DELETE CASCADE,
    numero_mesa INTEGER,
    mesero_id BIGINT REFERENCES users(id) ON DELETE SET NULL,
    mesero_nombre VARCHAR(150) NOT NULL,
    motivo VARCHAR(255) NOT NULL,
    estado VARCHAR(30) NOT NULL DEFAULT 'PENDIENTE',
    resuelto_por VARCHAR(150),
    fecha_solicitud TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    fecha_resolucion TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_solicitudes_anulacion_estado
    ON solicitudes_anulacion (estado, fecha_solicitud DESC);
