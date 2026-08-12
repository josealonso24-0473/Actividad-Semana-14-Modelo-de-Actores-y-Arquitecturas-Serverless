package com.example.actors;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.OneForOneStrategy;
import akka.actor.Props;
import akka.actor.SupervisorStrategy;
import akka.actor.Terminated;
import akka.event.Logging;
import akka.event.LoggingAdapter;
import scala.concurrent.duration.Duration;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Actor supervisor. Crea y administra un pool de WorkerActor y reparte
 * el trabajo entre ellos con una estrategia round-robin simple.
 *
 * La pieza central de este actor es supervisorStrategy(): define qué debe
 * ocurrir cuando UNO de sus hijos lanza una excepción no controlada.
 * Usamos OneForOneStrategy para que la decisión (reiniciar, detener,
 * escalar o reanudar) afecte SOLO al hijo que falló, no a todo el pool.
 */
public class SupervisorActor extends AbstractActor {

    private final LoggingAdapter log = Logging.getLogger(getContext().getSystem(), this);
    private final List<ActorRef> workers = new ArrayList<>();
    private final int poolSize;
    private int nextWorkerIndex = 0;

    public SupervisorActor(int poolSize) {
        this.poolSize = poolSize;
    }

    public static Props props(int poolSize) {
        return Props.create(SupervisorActor.class, () -> new SupervisorActor(poolSize));
    }

    @Override
    public void preStart() {
        for (int i = 0; i < poolSize; i++) {
            ActorRef worker = getContext().actorOf(WorkerActor.props(), "worker-" + i);
            // watch() nos notifica con Terminated si el worker muere
            // definitivamente (por ejemplo si se agotan los reintentos).
            getContext().watch(worker);
            workers.add(worker);
        }
        log.info("[SUPERVISOR] Iniciado con pool de {} workers", poolSize);
    }

    @Override
    public SupervisorStrategy supervisorStrategy() {
        return new OneForOneStrategy(
                10,                                            // máximo de reintentos
                Duration.create(1, TimeUnit.MINUTES),          // ventana de tiempo
                throwable -> {
                    log.error("[SUPERVISOR] Worker falló con: {}. Aplicando RESTART.",
                            throwable.getMessage());
                    // Decisión de supervisión: reiniciar SOLO ese worker.
                    // El buzón del actor se descarta, pero sus hermanos
                    // siguen funcionando sin ninguna interrupción.
                    return SupervisorStrategy.restart();
                }
        );
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Messages.Dispatch.class, this::dispatch)
                .match(Terminated.class, t ->
                        log.warning("[SUPERVISOR] Worker terminado permanentemente: {}",
                                t.getActor().path()))
                .build();
    }

    /**
     * Reenvía (forward) la tarea a un worker siguiendo round-robin.
     * forward() conserva como remitente al actor original (en nuestro caso,
     * el actor temporal creado por Patterns.ask desde el handler de Lambda),
     * de modo que el worker puede responder directamente a quien pidió el
     * trabajo sin que el supervisor tenga que hacer de intermediario.
     */
    private void dispatch(Messages.Dispatch msg) {
        ActorRef worker = workers.get(nextWorkerIndex);
        nextWorkerIndex = (nextWorkerIndex + 1) % workers.size();
        log.info("[SUPERVISOR] Despachando {} -> {}",
                msg.payload.getClass().getSimpleName(), worker.path().name());
        worker.forward(msg.payload, getContext());
    }
}
