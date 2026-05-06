package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
	"k8s.io/client-go/util/retry"
)

func main() {
	// Use slog for structured logging
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	slog.Info("Starting Reloader Controller 5.0", "mode", "Production")

	// 1. Connect to the cluster
	home := homedir.HomeDir()
	kubeconfig := filepath.Join(home, ".kube", "config")
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		slog.Error("Failed to build kubeconfig", "error", err)
		os.Exit(1)
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		slog.Error("Failed to create kubernetes client", "error", err)
		os.Exit(1)
	}

	// 2. Create Informer Factory
	factory := informers.NewSharedInformerFactory(clientset, time.Minute*10)
	secretInformer := factory.Core().V1().Secrets().Informer()
	configMapInformer := factory.Core().V1().ConfigMaps().Informer()
	deploymentInformer := factory.Apps().V1().Deployments().Informer()

	// Central function to handle changes
	handleResourceChange := func(resourceName string, resourceNamespace string, resourceType string, eventType string) {
		deployments := deploymentInformer.GetStore().List()
		for _, d := range deployments {
			deploy := d.(*appsv1.Deployment)
			
			// 1. Safety check: Only in the same namespace
			if deploy.Namespace != resourceNamespace {
				continue
			}

			// 2. Safety check: Opt-in (We don't want to restart system apps like coredns by mistake)
			if deploy.Annotations["reloader.lucentic.com/auto"] != "true" {
				continue
			}

			// 3. Check if the resource is used
			if isUsingResource(deploy, resourceName, resourceType) {
				slog.Info("Match found! Triggering restart", 
					"deployment", deploy.Name, 
					"namespace", deploy.Namespace,
					"reason", fmt.Sprintf("%s %s %s", eventType, resourceType, resourceName))
				
				err := restartDeployment(clientset, deploy.Namespace, deploy.Name)
				if err != nil {
					slog.Error("Failed to restart deployment", "name", deploy.Name, "error", err)
				} else {
					slog.Info("Rollout successfully triggered", "deployment", deploy.Name)
				}
			}
		}
	}

	// 3. Event Handlers for Secrets
	secretInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			s := obj.(*v1.Secret)
			handleResourceChange(s.Name, s.Namespace, "Secret", "ADD")
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldS := oldObj.(*v1.Secret)
			newS := newObj.(*v1.Secret)
			// Ignore "Resync" (if nothing changed in the API)
			if oldS.ResourceVersion == newS.ResourceVersion {
				return
			}
			handleResourceChange(newS.Name, newS.Namespace, "Secret", "UPDATE")
		},
	})

	// 3. Event Handlers for ConfigMaps
	configMapInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			cm := obj.(*v1.ConfigMap)
			handleResourceChange(cm.Name, cm.Namespace, "ConfigMap", "ADD")
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldCM := oldObj.(*v1.ConfigMap)
			newCM := newObj.(*v1.ConfigMap)
			// Ignore "Resync"
			if oldCM.ResourceVersion == newCM.ResourceVersion {
				return
			}
			handleResourceChange(newCM.Name, newCM.Namespace, "ConfigMap", "UPDATE")
		},
	})

	// 4. Start the factory
	stopCh := make(chan struct{})
	defer close(stopCh)
	defer runtime.HandleCrash()

	go factory.Start(stopCh)
	
	slog.Info("Waiting for cache sync...")
	if !cache.WaitForCacheSync(stopCh, secretInformer.HasSynced, configMapInformer.HasSynced, deploymentInformer.HasSynced) {
		return
	}

	slog.Info("Reloader is active. Monitoring Secrets and ConfigMaps.")
	<-stopCh
}

// restartDeployment triggers a rolling update by adding/updating a timestamp annotation
func restartDeployment(clientset *kubernetes.Clientset, namespace, name string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		result, err := clientset.AppsV1().Deployments(namespace).Get(context.TODO(), name, metav1.GetOptions{})
		if err != nil {
			return err
		}

		if result.Spec.Template.Annotations == nil {
			result.Spec.Template.Annotations = make(map[string]string)
		}
		// This line forces a new rollout
		result.Spec.Template.Annotations["reloader.lucentic.com/restartedAt"] = time.Now().Format(time.RFC3339)

		_, err = clientset.AppsV1().Deployments(namespace).Update(context.TODO(), result, metav1.UpdateOptions{})
		return err
	})
}

// isUsingResource checks if a Deployment references a specific Secret or ConfigMap
func isUsingResource(deploy *appsv1.Deployment, resourceName string, resourceType string) bool {
	for _, container := range deploy.Spec.Template.Spec.Containers {
		// Check env (e.g. DB_PASSWORD from Secret)
		for _, env := range container.Env {
			if env.ValueFrom != nil {
				if resourceType == "Secret" && env.ValueFrom.SecretKeyRef != nil && env.ValueFrom.SecretKeyRef.Name == resourceName {
					return true
				}
				if resourceType == "ConfigMap" && env.ValueFrom.ConfigMapKeyRef != nil && env.ValueFrom.ConfigMapKeyRef.Name == resourceName {
					return true
				}
			}
		}
		// Check envFrom (loads entire config as env vars)
		for _, envFrom := range container.EnvFrom {
			if resourceType == "Secret" && envFrom.SecretRef != nil && envFrom.SecretRef.Name == resourceName {
				return true
			}
			if resourceType == "ConfigMap" && envFrom.ConfigMapRef != nil && envFrom.ConfigMapRef.Name == resourceName {
				return true
			}
		}
	}

	// Check Volumes (files mounted into the pod)
	for _, vol := range deploy.Spec.Template.Spec.Volumes {
		if resourceType == "Secret" && vol.Secret != nil && vol.Secret.SecretName == resourceName {
			return true
		}
		if resourceType == "ConfigMap" && vol.ConfigMap != nil && vol.ConfigMap.Name == resourceName {
			return true
		}
	}

	return false
}
