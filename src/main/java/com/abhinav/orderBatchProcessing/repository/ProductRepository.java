package com.abhinav.orderBatchProcessing.repository;

import com.abhinav.orderBatchProcessing.entity.Product;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProductRepository extends JpaRepository<Product, Long> {
}
