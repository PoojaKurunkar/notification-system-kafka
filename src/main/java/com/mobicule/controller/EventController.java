package com.mobicule.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.mobicule.dto.Customer;
import com.mobicule.service.KafkaMsgPublisher;

@RestController
@RequestMapping("/producer-app")
public class EventController {

	@Autowired
	private KafkaMsgPublisher publisher;

	@GetMapping("/publish/{msg}")
	public ResponseEntity<?> publishMessage(@PathVariable String msg) {
		try {
			for (int i = 0; i <= 10000; i++) {
				publisher.sendMessageToTopic(msg + "-------------");
			}

			return ResponseEntity.ok("message published successfully");
		} catch (Exception e) {
			return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
		}
	}

	@PostMapping("/publish")
	public void publishCompleteMessage(@RequestBody Customer c) {
		

		try {
			for (int i = 0; i <= 100000; i++) {
				publisher.sendObjectToTopic(c);
				System.out.println("output is" + c.toString() + "-------");
			}

		} catch (Exception e) {
			System.out.println("Exception is" + e + "-------");
		}
	}
}
