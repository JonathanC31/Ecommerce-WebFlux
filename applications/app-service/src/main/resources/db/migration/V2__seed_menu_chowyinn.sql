-- ============================================================================
-- Semilla idempotente del menú oficial - Restaurante Chino Chow Yinn
-- Categorías y formato de porciones/(Fines de semana) compatibles 100% con Angular y Agente IA
-- ============================================================================

INSERT INTO productos (nombre, categoria, precio_unitario, imagen_url, disponible)
SELECT v.nombre, v.categoria, v.precio_unitario, NULL, TRUE
FROM (
    VALUES
        -- 1. Categoría: Valenciano (12 presentaciones)
        ('Arroz a la Valenciana con Pollo - Caja (7 porciones)', 'Valenciano', 65000.00),
        ('Arroz a la Valenciana con Pollo - Media (4 porciones)', 'Valenciano', 40000.00),
        ('Arroz a la Valenciana con Pollo - Cuarto (2 porciones)', 'Valenciano', 28000.00),
        ('Arroz a la Valenciana con Pollo - Bandeja (1 porción)', 'Valenciano', 14000.00),

        ('Arroz a la Valenciana con Pollo Broaster - Caja (7 porciones)', 'Valenciano', 65000.00),
        ('Arroz a la Valenciana con Pollo Broaster - Media (4 porciones)', 'Valenciano', 40000.00),
        ('Arroz a la Valenciana con Pollo Broaster - Cuarto (2 porciones)', 'Valenciano', 28000.00),
        ('Arroz a la Valenciana con Pollo Broaster - Bandeja (1 porción)', 'Valenciano', 14000.00),

        ('Arroz a la Valenciana con Costilla - Caja (7 porciones)', 'Valenciano', 65000.00),
        ('Arroz a la Valenciana con Costilla - Media (4 porciones)', 'Valenciano', 38000.00),
        ('Arroz a la Valenciana con Costilla - Cuarto (2 porciones)', 'Valenciano', 28000.00),
        ('Arroz a la Valenciana con Costilla - Bandeja (1 porción)', 'Valenciano', 14000.00),

        -- 2. Categoría: Todas las Carnes (7 presentaciones)
        ('Arroz con Todas las Carnes con Pollo - Caja (8 porciones)', 'Todas las Carnes', 95000.00),
        ('Arroz con Todas las Carnes con Pollo - Media (4 porciones)', 'Todas las Carnes', 53000.00),
        ('Arroz con Todas las Carnes con Pollo - Cuarto (2 porciones)', 'Todas las Carnes', 32000.00),

        ('Arroz con Todas las Carnes - Caja (8 porciones)', 'Todas las Carnes', 60000.00),
        ('Arroz con Todas las Carnes - Media (4 porciones)', 'Todas las Carnes', 35000.00),
        ('Arroz con Todas las Carnes - Cuarto (2 porciones)', 'Todas las Carnes', 22000.00),
        ('Arroz con Todas las Carnes - Bandeja (1 porción)', 'Todas las Carnes', 12000.00),

        -- 3. Categoría: Paisa (4 presentaciones)
        ('Arroz Paisa - Caja (8 porciones)', 'Paisa', 60000.00),
        ('Arroz Paisa - Media (4 porciones)', 'Paisa', 35000.00),
        ('Arroz Paisa - Cuarto (2 porciones)', 'Paisa', 22000.00),
        ('Arroz Paisa - Bandeja (1 porción)', 'Paisa', 12000.00),

        -- 4. Categoría: Especiales (16 presentaciones)
        ('Arroz con Camarón y Pollo - Caja (8 porciones)', 'Especiales', 70000.00),
        ('Arroz con Camarón y Pollo - Media (4 porciones)', 'Especiales', 40000.00),
        ('Arroz con Camarón y Pollo - Cuarto (2 porciones)', 'Especiales', 28000.00),
        ('Arroz con Camarón y Pollo - Bandeja (1 porción)', 'Especiales', 15000.00),

        ('Chop Suey - Caja (6 porciones)', 'Especiales', 60000.00),
        ('Chop Suey - Media (3 porciones)', 'Especiales', 38000.00),
        ('Chop Suey - Cuarto (2 porciones)', 'Especiales', 28000.00),
        ('Chop Suey - Bandeja (1 porción)', 'Especiales', 15000.00),

        ('Spaguettis Chinos - Caja (6 porciones)', 'Especiales', 60000.00),
        ('Spaguettis Chinos - Media (3 porciones)', 'Especiales', 38000.00),
        ('Spaguettis Chinos - Cuarto (2 porciones)', 'Especiales', 28000.00),
        ('Spaguettis Chinos - Bandeja (1 porción)', 'Especiales', 15000.00),

        ('Tortilla China - Caja (6 porciones)', 'Especiales', 60000.00),
        ('Tortilla China - Media (3 porciones)', 'Especiales', 38000.00),
        ('Tortilla China - Cuarto (2 porciones)', 'Especiales', 28000.00),
        ('Tortilla China - Bandeja (1 porción)', 'Especiales', 15000.00),

        -- 5. Categoría: Pollo (6 presentaciones)
        ('Pollo Brostead - Entero', 'Pollo', 38000.00),
        ('Pollo Brostead - Medio', 'Pollo', 20000.00),
        ('Pollo Brostead - Cuarto', 'Pollo', 12000.00),

        ('Pollo Asado o Frito - Entero (Fines de semana)', 'Pollo', 38000.00),
        ('Pollo Asado o Frito - Medio (Fines de semana)', 'Pollo', 20000.00),
        ('Pollo Asado o Frito - Cuarto (Fines de semana)', 'Pollo', 12000.00)
) AS v(nombre, categoria, precio_unitario)
WHERE NOT EXISTS (
    SELECT 1 FROM productos p WHERE LOWER(p.nombre) = LOWER(v.nombre)
);
