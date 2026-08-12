# Actor Serverless — Modelo de Actores + AWS Lambda

Microservicio que implementa el **Modelo de Actores** con **Akka (Java)** y lo
expone como función **serverless** en **AWS Lambda** detrás de **API Gateway**.

## Arquitectura

```
Cliente HTTP
    |
    v
API Gateway  ->  POST /tasks  { "operation": "sum" | "string" | "fail", ... }
    |
    v
AWS Lambda (LambdaHandler)
    |  Patterns.ask(SUPERVISOR, Dispatch(payload))
    v
SupervisorActor  (OneForOneStrategy -> restart)
    |-- worker-0
    |-- worker-1
    |-- worker-2
    |-- worker-3   (round-robin)
```

- **`Messages.java`**: mensajes inmutables (`SumTask`, `StringTask`, `FailTask`,
  `TaskResult`, `Dispatch`) que viajan entre actores.
- **`WorkerActor.java`**: procesa una tarea a la vez; si recibe `FailTask`
  lanza una excepción para simular un fallo real.
- **`SupervisorActor.java`**: crea el pool de workers, reparte trabajo
  round-robin y define la `supervisorStrategy()` que reinicia (restart) a
  cualquier worker que falle, sin afectar a los demás.
- **`LambdaHandler.java`**: punto de entrada de AWS Lambda; traduce HTTP <->
  mensajes de actor usando el patrón `ask`.

## Operaciones soportadas (`operation`)

| operation | payload adicional             | resultado                          |
|-----------|--------------------------------|-------------------------------------|
| `sum`     | `"data": [1,2,3]`              | suma de los enteros                 |
| `string`  | `"text": "...", "op": "upper" \| "reverse" \| "length"` | texto procesado |
| `fail`    | (ninguno)                      | fuerza un fallo intencional del worker; dispara el restart del supervisor |

## Requisitos

- Java 11+
- Maven 3.6+
- AWS CLI configurado (`aws configure`)
- AWS SAM CLI

## Build local

```bash
mvn clean package
```

Esto genera `target/actor-serverless-1.0.0.jar` (fat-jar) gracias al plugin
`maven-shade-plugin` configurado en `pom.xml`.

## Pruebas locales con SAM (sin desplegar a AWS)

```bash
sam local invoke ActorServerlessFunction --event test-events/event-sum.json
sam local invoke ActorServerlessFunction --event test-events/event-string.json
sam local invoke ActorServerlessFunction --event test-events/event-fail.json
```

El evento `event-fail.json` es el que demuestra la tolerancia a fallos: la
petición individual devuelve un error 500 (porque el worker nunca llega a
responder), pero el log muestra cómo el supervisor reinicia el worker
afectado, y la siguiente petición (`event-sum.json`, por ejemplo) se sirve
con normalidad usando ese mismo worker ya recuperado.

## Despliegue en AWS

```bash
./deploy.sh
```

El script compila el proyecto, valida y empaqueta la plantilla SAM
(`template.yaml`), y despliega el stack `actor-serverless-stack`. Al finalizar
imprime el comando para consultar la URL pública del endpoint (`ApiUrl`).

## Prueba contra el endpoint desplegado

```bash
curl -X POST https://<api-id>.execute-api.<region>.amazonaws.com/Prod/tasks \
  -H "Content-Type: application/json" \
  -d '{"operation": "sum", "data": [10, 20, 30]}'
```

Respuesta esperada:

```json
{"success": true, "result": "60"}
```

## Por qué Akka + Lambda

- **Aislamiento y sin locks**: cada worker tiene su propio estado; el
  paralelismo se logra con mensajes, no con memoria compartida.
- **Tolerancia a fallos real**: un worker puede fallar y ser reiniciado
  automáticamente sin afectar a las peticiones concurrentes.
- **Escala serverless**: AWS Lambda escala automáticamente el número de
  contenedores/instancias según la carga entrante, sin gestión manual de
  servidores, con coste pay-per-use.
- **Reuso de contenedor**: el `ActorSystem` y el `SupervisorActor` se crean
  como campos estáticos, aprovechando los "warm starts" de Lambda para no
  reconstruir el pool de actores en cada invocación.

## Repositorio

Código fuente completo, `pom.xml`, `template.yaml`, `deploy.sh` y eventos de
prueba incluidos en este repositorio.
