package com.example.lambda;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;
import akka.pattern.Patterns;
import akka.util.Timeout;
import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.APIGatewayProxyRequestEvent;
import com.amazonaws.services.lambda.runtime.events.APIGatewayProxyResponseEvent;
import com.example.actors.Messages;
import com.example.actors.SupervisorActor;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import scala.concurrent.Await;
import scala.concurrent.Future;
import scala.concurrent.duration.Duration;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Punto de entrada de AWS Lambda. Traduce peticiones HTTP (API Gateway)
 * en mensajes para el sistema de actores y traduce las respuestas de los
 * actores de vuelta a JSON.
 *
 * IMPORTANTE sobre el modelo de ejecución serverless:
 * - ActorSystem y SUPERVISOR se crean como campos estáticos, FUERA del
 *   método handleRequest(). Esto aprovecha el "reuso de contenedor" de
 *   AWS Lambda: si la misma instancia atiende varias invocaciones
 *   (warm start), el sistema de actores y sus workers sobreviven entre
 *   invocaciones, evitando el coste de arrancarlos en cada petición.
 * - Si Lambda decide crear una instancia nueva del contenedor (cold
 *   start) o la anterior se recicla, el bloque estático se ejecuta de
 *   nuevo y se crea un ActorSystem limpio.
 */
public class LambdaHandler implements RequestHandler<APIGatewayProxyRequestEvent, APIGatewayProxyResponseEvent> {

    private static final ActorSystem SYSTEM = ActorSystem.create("serverless-actors-system");
    private static final ActorRef SUPERVISOR = SYSTEM.actorOf(SupervisorActor.props(4), "supervisor");
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Timeout ASK_TIMEOUT = new Timeout(Duration.create(5, TimeUnit.SECONDS));

    @Override
    public APIGatewayProxyResponseEvent handleRequest(APIGatewayProxyRequestEvent request, Context context) {
        Map<String, String> headers = new HashMap<>();
        headers.put("Content-Type", "application/json");

        APIGatewayProxyResponseEvent response = new APIGatewayProxyResponseEvent().withHeaders(headers);

        try {
            JsonNode body = MAPPER.readTree(request.getBody());
            String operation = body.get("operation").asText();
            Object payload = buildPayload(operation, body);

            context.getLogger().log("Petición recibida. operation=" + operation + "\n");

            // Patterns.ask crea un actor temporal que espera EXACTAMENTE
            // una respuesta; así podemos convertir el paradigma asíncrono
            // de actores en una respuesta síncrona HTTP.
            Future<Object> future = Patterns.ask(SUPERVISOR, new Messages.Dispatch(payload), ASK_TIMEOUT);
            Messages.TaskResult result = (Messages.TaskResult) Await.result(future, ASK_TIMEOUT.duration());

            Map<String, Object> responseBody = new HashMap<>();
            responseBody.put("success", result.success);
            responseBody.put("result", result.value);

            response.withStatusCode(200).withBody(MAPPER.writeValueAsString(responseBody));
            context.getLogger().log("Respuesta enviada: " + responseBody + "\n");

        } catch (Exception e) {
            // Aquí llegan, por ejemplo, los AskTimeoutException que se
            // producen cuando un worker falla intencionalmente (FailTask)
            // y por tanto nunca responde al ask. El worker se reinicia en
            // segundo plano gracias a la supervisorStrategy, y la siguiente
            // petición HTTP ya lo encuentra operativo de nuevo.
            context.getLogger().log("Error procesando la petición: " + e + "\n");
            Map<String, Object> errorBody = new HashMap<>();
            errorBody.put("success", false);
            errorBody.put("error", e.getMessage());
            try {
                response.withStatusCode(500).withBody(MAPPER.writeValueAsString(errorBody));
            } catch (Exception ignored) {
                response.withStatusCode(500).withBody("{\"success\":false}");
            }
        }

        return response;
    }

    private Object buildPayload(String operation, JsonNode body) {
        switch (operation) {
            case "sum":
                List<Integer> numbers = MAPPER.convertValue(
                        body.get("data"),
                        MAPPER.getTypeFactory().constructCollectionType(List.class, Integer.class));
                return new Messages.SumTask(numbers);
            case "string":
                return new Messages.StringTask(body.get("text").asText(), body.get("op").asText());
            case "fail":
                return new Messages.FailTask();
            default:
                throw new IllegalArgumentException("Operación desconocida: " + operation);
        }
    }
}
