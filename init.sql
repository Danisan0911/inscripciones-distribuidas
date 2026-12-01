CREATE TABLE cursos (
    id                 SERIAL       PRIMARY KEY,
    codigo             VARCHAR(20)  NOT NULL UNIQUE,
    nombre             VARCHAR(100) NOT NULL,
    cupos_totales      INTEGER      NOT NULL CHECK (cupos_totales >= 0),
    cupos_disponibles  INTEGER      NOT NULL CHECK (cupos_disponibles >= 0)
);

CREATE TABLE inscripciones (
    id                 UUID         PRIMARY KEY,
    curso_id           INTEGER      NOT NULL REFERENCES cursos(id),
    codigo_estudiante  VARCHAR(20)  NOT NULL,
    fecha_registro     TIMESTAMP    NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_estudiante_curso UNIQUE (curso_id, codigo_estudiante)
);

INSERT INTO cursos (codigo, nombre, cupos_totales, cupos_disponibles) VALUES
    ('ELEC-101', 'Inteligencia Artificial Aplicada', 30, 30),
    ('ELEC-102', 'Computación en la Nube',           20,  5),
    ('ELEC-103', 'Ciberseguridad Básica',            25,  0);