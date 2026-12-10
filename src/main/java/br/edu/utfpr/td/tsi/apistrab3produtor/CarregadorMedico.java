package br.edu.utfpr.td.tsi.apistrab3produtor;
import jakarta.annotation.PostConstruct;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.MappingIterator;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;

@Component
public class CarregadorMedico {
    private final RabbitTemplate rabbitTemplate;
    private final Queue queue;
    private final JsonMapper jsonMapper;
    private final Resource medicosResource;

    public CarregadorMedico(RabbitTemplate rabbitTemplate, @Value("${medico.queue}") String queue, JsonMapper jsonMapper,
                            @Value("${medico.arquivo}") Resource medicosResource) {
        this.rabbitTemplate = rabbitTemplate;
        this.queue = new Queue(queue, true);
        this.jsonMapper = jsonMapper;
        this.medicosResource = medicosResource;
    }

    @PostConstruct
    public void init() {
        try (InputStream is = medicosResource.getInputStream();
             MappingIterator<JsonNode> iterator = jsonMapper.readerFor(JsonNode.class).readValues(is)) {

            while (iterator.hasNext()) {
                JsonNode element = iterator.next();
                String jsonString = jsonMapper.writeValueAsString(element);
                rabbitTemplate.convertAndSend(queue.getName(), jsonString);
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
