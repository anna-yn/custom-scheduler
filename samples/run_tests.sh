#!/bin/bash

echo "=== Test 1: Priority Scheduling ==="
kubectl delete pods --all
kubectl apply -f samples/test-priority-basic.yaml
sleep 10
kubectl get pods -o wide
echo "Expected: priority-100, 50, 25 Running; priority-10 Pending"
read -p "Press enter to continue..."

echo "=== Test 2: Gang Success ==="
kubectl delete pods --all
kubectl apply -f samples/test-gang-success.yaml
sleep 10
kubectl get pods -o wide
echo "Expected: Both gang pods Running"
read -p "Press enter to continue..."

echo "=== Test 3: Gang Failure ==="
kubectl delete pods --all
kubectl apply -f samples/test-gang-failure.yaml
sleep 10
kubectl get pods
echo "Expected: All 4 gang pods Pending"
read -p "Press enter to continue..."

echo "=== Test 4: Preemption ==="
kubectl delete pods --all
kubectl apply -f samples/test-preemption.yaml
sleep 10
echo "Cluster filled, now deploying preemptor..."
kubectl apply -f samples/test-preemption-attacker.yaml
sleep 15
kubectl get pods -o wide
echo "Expected: preemptor Running, victim-1 (lowest priority) evicted"
read -p "Press enter to continue..."

echo "=== Cleanup ==="
kubectl delete pods --all