package com.example.actors;

import akka.actor.AbstractActor;
import akka.actor.Props;
import akka.event.Logging;
import akka.event.LoggingAdapter;

/**
 * Actor "trabajador". Cada instancia mantiene su propio estado interno
 * (aislado del resto de actores, sin memoria compartida) y procesa un
 * mensaje a la vez, en orden, dentro de su buzón (mailbox).
 *
 * Si una excepción escapa de un handler, el actor NO se cae de forma
 * silenciosa: Akka captura la excepción y consulta al padre (el
 * SupervisorActor) qué hacer, según su supervisorStrategy().
 */
public class WorkerActor extends AbstractActor {

    private final LoggingAdapter log = Logging.getLogger(getContext().getSystem(), this);

    // Contador de tareas procesadas por esta instancia concreta del worker.
    // Sirve para demostrar en los logs que, tras un restart, el contador
    // vuelve a cero porque se crea una instancia nueva del actor.
    private int processedTasks = 0;

    public static Props props() {
        return Props.create(WorkerActor.class);
    }

    @Override
    public void preStart() {
        log.info("[WORKER] {} iniciado (tareas procesadas reseteadas a 0)",
                getSelf().path().name());
    }

    @Override
    public void postStop() {
        log.info("[WORKER] {} detenido tras procesar {} tarea(s)",
                getSelf().path().name(), processedTasks);
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Messages.SumTask.class, this::handleSum)
                .match(Messages.StringTask.class, this::handleString)
                .match(Messages.FailTask.class, this::handleFail)
                .build();
    }

    private void handleSum(Messages.SumTask task) {
        processedTasks++;
        log.info("[WORKER] {} sumando {}", getSelf().path().name(), task.numbers);
        int result = task.numbers.stream().mapToInt(Integer::intValue).sum();
        getSender().tell(new Messages.TaskResult(true, String.valueOf(result), null), getSelf());
    }

    private void handleString(Messages.StringTask task) {
        processedTasks++;
        log.info("[WORKER] {} procesando string '{}' con operación '{}'",
                getSelf().path().name(), task.text, task.operation);

        String result;
        switch (task.operation) {
            case "upper":
                result = task.text.toUpperCase();
                break;
            case "reverse":
                result = new StringBuilder(task.text).reverse().toString();
                break;
            case "length":
                result = String.valueOf(task.text.length());
                break;
            default:
                // Excepción intencional: operación no soportada.
                throw new IllegalArgumentException("Operación no soportada: " + task.operation);
        }
        getSender().tell(new Messages.TaskResult(true, result, null), getSelf());
    }

    /**
     * Simula un fallo interno grave (por ejemplo, una dependencia caída o
     * un bug). Lanzar la excepción aquí, dentro del hilo del actor, es lo
     * que dispara la supervisorStrategy() del padre.
     */
    private void handleFail(Messages.FailTask task) {
        log.warning("[WORKER] {} va a fallar intencionalmente...", getSelf().path().name());
        throw new RuntimeException("Fallo simulado en " + getSelf().path().name());
    }
}
