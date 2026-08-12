package com.example.actors;

import java.io.Serializable;
import java.util.List;

/**
 * Contenedor de todos los mensajes que viajan entre el SupervisorActor
 * y los WorkerActor. En Akka la comunicación entre actores es SIEMPRE
 * asíncrona y por mensajes inmutables: nunca se comparte estado mutable
 * ni se usan locks.
 */
public class Messages {

    /** Petición: sumar una lista de enteros. */
    public static class SumTask implements Serializable {
        public final List<Integer> numbers;
        public SumTask(List<Integer> numbers) {
            this.numbers = numbers;
        }
    }

    /** Petición: aplicar una operación de texto (upper, reverse, length). */
    public static class StringTask implements Serializable {
        public final String text;
        public final String operation;
        public StringTask(String text, String operation) {
            this.text = text;
            this.operation = operation;
        }
    }

    /** Petición especial usada para simular un fallo intencional en el worker. */
    public static class FailTask implements Serializable {
    }

    /** Respuesta genérica que cualquier worker devuelve al remitente original. */
    public static class TaskResult implements Serializable {
        public final boolean success;
        public final String value;
        public final String error;
        public TaskResult(boolean success, String value, String error) {
            this.success = success;
            this.value = value;
            this.error = error;
        }
    }

    /**
     * Envoltorio que el SupervisorActor recibe desde el exterior (por ejemplo
     * desde el handler de Lambda) y que reenvía (forward) a un worker
     * disponible, conservando la identidad del remitente original.
     */
    public static class Dispatch implements Serializable {
        public final Object payload;
        public Dispatch(Object payload) {
            this.payload = payload;
        }
    }
}
