package com.lta.backend.listeners;

import lombok.extern.log4j.Log4j2;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.stereotype.Component;

@Log4j2 //recibe mensajes, les pone fecha, decide si van a un archivo .log y gestiona cuando borrar archivos viejos
@Component //anotacion generica cuando la clase suele no tener relacion directa con las demas, puede tomar la accion de restcontroller, service, repository
public class StrConsumerListener {

    @KafkaListener(groupId = "group-1",
            topicPartitions = @TopicPartition(topic = "str-topic",partitions = {"0"})
            ,containerFactory = "strContainerFactory") //anotacion para estar escuchando de kafka de una particion del topic especifica
    public void listener1(String message){
        log.info("LISTENER-1 :: RECIBIENDO UN  MENSAJE {}",message);
    }

    @KafkaListener(groupId = "group-1",
            topicPartitions = @TopicPartition(topic = "str-topic",partitions = {"1"})
            ,containerFactory = "strContainerFactory")    public void listener2(String message){
        log.info("LISTENER-2 :: RECIBIENDO UN  MENSAJE {}",message);
    }

    //anotacion para estar escuchando de kafka, escucha todas las particiones
    @KafkaListener(groupId = "group-2",topics = "str-topic",containerFactory = "validMessageContainerFactory")
    public void listener3(String message){
        log.info("LISTENER-3 :: RECIBIENDO UN  MENSAJE {}",message);
    }

}
