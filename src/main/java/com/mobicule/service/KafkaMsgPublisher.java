package com.mobicule.service;

import java.util.concurrent.CompletableFuture;


import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import com.mobicule.dto.Customer;

@Service
public class KafkaMsgPublisher {

	@Autowired
	private KafkaTemplate<String, Object> template;

	public void sendMessageToTopic(String message) {

		CompletableFuture<SendResult<String, Object>> result = template.send("mar07", message);
		result.whenComplete((output,ex)->{
			if(ex==null) {
				System.out.println("output is" + output.getRecordMetadata().offset() +" ------- " +  output.getRecordMetadata().partition() + "--------------");
			}
			else {
				System.out.println("exception is---------------" + ex);
			}
		});
		
		//we can set the parttion like
		template.send("mar07",1,null, "thyj"); 
		template.send("mar07",1,null, "sxsc"); 
		template.send("mar07",2,null, "ergtrh"); 
		template.send("mar07",2,null, "tnnhyj"); 
		template.send("mar07",3,null, "kioloi"); 
		template.send("mar07",3,null, "vbvbv"); 
		//we can set the parttion like

	}
	
	
	public void sendObjectToTopic(Customer c) {

		CompletableFuture<SendResult<String, Object>> result = template.send("mar07_1", c);
		result.whenComplete((output,ex)->{
			if(ex==null) {
				System.out.println("output is" + output.getRecordMetadata().offset() +" ------- " +  output.getRecordMetadata().partition() + "--------------");
			}
			else {
				System.out.println("exception is---------------" + ex);
			}
		});
	}

}
