package com.abhinav.orderBatchProcessing.service;

import com.abhinav.orderBatchProcessing.entity.Product;
import com.abhinav.orderBatchProcessing.repository.ProductRepository;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;

@Service
public class ProductServiceV2 {

    private final ProductRepository repository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String topicName;
    private final Executor productExecutor;


    public ProductServiceV2(ProductRepository repository, KafkaTemplate<String, String> kafkaTemplate,
                            ObjectMapper objectMapper, @Value("${product.discount.update.topic}") String topicName,
                            @Qualifier("productExecutor") Executor productExecutor) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.topicName = topicName;
        this.productExecutor = productExecutor;
    }


    public String resetRecords() {
        repository.findAll()
                .forEach(product -> {
                    product.setOfferApplied(false);
                    product.setPriceAfterDiscount(product.getPrice());
                    product.setDiscountPercentage(0);
                    repository.save(product);
                });
        return "Data Reset to DB";
    }


    public void executeProductIds(List<Long> productIds) {

        List<List<Long>> batches = splitIntoBatches(productIds, 50);

        // Pass productExecutor explicitly to CompletableFuture
        List<CompletableFuture<Void>> futures = batches.stream()
                .map(batch -> CompletableFuture.runAsync(() -> processBatch(batch), productExecutor))
                .collect(Collectors.toList());

        // Block and wait until all batch futures complete
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

    }

    // Process each batch in bulk rather than item-by-item
    private void processBatch(List<Long> batchIds) {
        System.out.println("Processing batch of size " + batchIds.size() + " by thread " + Thread.currentThread().getName());

        // 1. Bulk fetch
        List<Product> products = repository.findAllById(batchIds);

        // 2. Update logic
        products.forEach(this::updateDiscountedPrice);

        // 3. Bulk DB save (1 query instead of 50)
        List<Product> updatedProducts = repository.saveAll(products);

        // 4. Publish Kafka events
        updatedProducts.forEach(this::publishProductEvent);
    }

    private void updateDiscountedPrice(Product product) {
        double price = product.getPrice();
        int discountPercentage = (price >= 1000) ? 10 : (price > 500 ? 5 : 0);
        double priceAfterDiscount = price - (price * discountPercentage / 100);

        if (discountPercentage > 0) {
            product.setOfferApplied(true);
        }
        product.setDiscountPercentage(discountPercentage);
        product.setPriceAfterDiscount(priceAfterDiscount);
    }

    private void publishProductEvent(Product product) {
        try {
            String productJson = objectMapper.writeValueAsString(product);
            kafkaTemplate.send(topicName, productJson);
        } catch (Exception e) {
            throw new RuntimeException("Failed to convert product to JSON", e);
        }
    }

    public List<Long> getProductIds() {
        return repository.findAll()
                .stream()
                .map(Product::getId)
                .collect(Collectors.toList());
    }

    //batch List<Long> 1-50 , 2-100  ..

    private List<List<Long>> splitIntoBatches(List<Long> productIds, int batchSize) {

        int totalSize = productIds.size();
        //300 - 100 -> 3
        int batchNums = (totalSize + batchSize - 1) / batchSize;
        //calculate number of batch
        List<List<Long>> batches = new ArrayList<>();

        for (int i = 0; i < batchNums; i++) {
            int start = i * batchSize;// 0 , 51 ,100
            int end = Math.min(totalSize, (i + 1) * batchSize);// 50 , 100
            batches.add(productIds.subList(start, end));
        }


        return batches;
    }
}