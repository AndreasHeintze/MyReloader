package main

import (
	"context"
	"crypto/sha1"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
)

type Controller struct {
	clientset          *kubernetes.Clientset
	deploymentInformer cache.SharedIndexInformer
	secretInformer     cache.SharedIndexInformer
	configMapInformer  cache.SharedIndexInformer
	queue              workqueue.TypedRateLimitingInterface[string]
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	slog.Info("Starting Reloader Controller 6.1 (The Optimized Edition)")

	config, err := rest.InClusterConfig()
	if err != nil {
		slog.Info("Not running in-cluster, falling back to kubeconfig")
		home := homedir.HomeDir()
		kubeconfig := filepath.Join(home, ".kube", "config")
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			slog.Error("Failed to build kubeconfig", "error", err)
			os.Exit(1)
		}
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		slog.Error("Failed to create kubernetes client", "error", err)
		os.Exit(1)
	}

	factory := informers.NewSharedInformerFactory(clientset, time.Minute*10)
	secretInformer := factory.Core().V1().Secrets().Informer()
	configMapInformer := factory.Core().V1().ConfigMaps().Informer()
	deploymentInformer := factory.Apps().V1().Deployments().Informer()

	c := &Controller{
		clientset:          clientset,
		deploymentInformer: deploymentInformer,
		secretInformer:     secretInformer,
		configMapInformer:  configMapInformer,
		queue:              workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]()),
	}

	handleResourceEvent := func(obj interface{}, resourceType string) {
		var name, namespace string
		var dataHash string

		if resourceType == "Secret" {
			s := obj.(*v1.Secret)
			name, namespace = s.Name, s.Namespace
			dataHash = getSecretHash(s)
		} else {
			cm := obj.(*v1.ConfigMap)
			name, namespace = cm.Name, cm.Namespace
			dataHash = getConfigMapHash(cm)
		}

		deployments := deploymentInformer.GetStore().List()
		slog.Info(fmt.Sprintf("[%s] Event received", resourceType), "name", name, "cachedDeployments", len(deployments))

		for _, d := range deployments {
			deploy := d.(*appsv1.Deployment)
			if deploy.Namespace == namespace &&
				deploy.Annotations["reloader.lucentic.com/auto"] == "true" &&
				isUsingResource(deploy, name, resourceType) {

				annotationKey := fmt.Sprintf("reloader.lucentic.com/%s-%s-hash", resourceType, name)
				oldHash := deploy.Spec.Template.Annotations[annotationKey]

				if oldHash != dataHash {
					key := fmt.Sprintf("%s/%s", deploy.Namespace, deploy.Name)
					c.queue.Add(key)
					slog.Info("Queueing deployment due to resource change", "deployment", key, "resource", name)
				}
			}
		}
	}

	handleDeploymentEvent := func(obj interface{}) {
		deploy := obj.(*appsv1.Deployment)
		if deploy.Annotations["reloader.lucentic.com/auto"] != "true" {
			return
		}

		needsRestart := false

		// We use a label to break out of nested loops quickly
		CheckLoop:
		for _, container := range deploy.Spec.Template.Spec.Containers {
			// 1. Check Env
			for _, env := range container.Env {
				if env.ValueFrom != nil {
					if env.ValueFrom.SecretKeyRef != nil {
						sName := env.ValueFrom.SecretKeyRef.Name
						if sObj, exists, _ := secretInformer.GetStore().GetByKey(deploy.Namespace + "/" + sName); exists {
							if getSecretHash(sObj.(*v1.Secret)) != deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/Secret-%s-hash", sName)] {
								needsRestart = true
								break CheckLoop
							}
						}
					}
					if env.ValueFrom.ConfigMapKeyRef != nil {
						cmName := env.ValueFrom.ConfigMapKeyRef.Name
						if cmObj, exists, _ := configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
							if getConfigMapHash(cmObj.(*v1.ConfigMap)) != deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/ConfigMap-%s-hash", cmName)] {
								needsRestart = true
								break CheckLoop
							}
						}
					}
				}
			}
			// 2. Check EnvFrom
			for _, envFrom := range container.EnvFrom {
				if envFrom.SecretRef != nil {
					sName := envFrom.SecretRef.Name
					if sObj, exists, _ := secretInformer.GetStore().GetByKey(deploy.Namespace + "/" + sName); exists {
						if getSecretHash(sObj.(*v1.Secret)) != deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/Secret-%s-hash", sName)] {
							needsRestart = true
							break CheckLoop
						}
					}
				}
				if envFrom.ConfigMapRef != nil {
					cmName := envFrom.ConfigMapRef.Name
					if cmObj, exists, _ := configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
						if getConfigMapHash(cmObj.(*v1.ConfigMap)) != deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/ConfigMap-%s-hash", cmName)] {
							needsRestart = true
							break CheckLoop
						}
					}
				}
			}
		}

		// 3. Check Volumes
		if !needsRestart {
			for _, vol := range deploy.Spec.Template.Spec.Volumes {
				if vol.Secret != nil {
					sName := vol.Secret.SecretName
					if sObj, exists, _ := secretInformer.GetStore().GetByKey(deploy.Namespace + "/" + sName); exists {
						if getSecretHash(sObj.(*v1.Secret)) != deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/Secret-%s-hash", sName)] {
							needsRestart = true
							break
						}
					}
				}
				if vol.ConfigMap != nil {
					cmName := vol.ConfigMap.Name
					if cmObj, exists, _ := configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
						if getConfigMapHash(cmObj.(*v1.ConfigMap)) != deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/ConfigMap-%s-hash", cmName)] {
							needsRestart = true
							break
						}
					}
				}
			}
		}

		if needsRestart {
			key := fmt.Sprintf("%s/%s", deploy.Namespace, deploy.Name)
			c.queue.Add(key)
			slog.Info("Queueing deployment due to outdated hashes on startup/update", "deployment", key)
		}
	}

	secretInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj interface{}) { handleResourceEvent(obj, "Secret") },
		UpdateFunc: func(oldObj, newObj interface{}) { handleResourceEvent(newObj, "Secret") },
	})

	configMapInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj interface{}) { handleResourceEvent(obj, "ConfigMap") },
		UpdateFunc: func(oldObj, newObj interface{}) { handleResourceEvent(newObj, "ConfigMap") },
	})

	deploymentInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { handleDeploymentEvent(obj) },
		UpdateFunc: func(oldObj, newObj interface{}) {
			if oldObj.(*appsv1.Deployment).ResourceVersion == newObj.(*appsv1.Deployment).ResourceVersion {
				return
			}
			handleDeploymentEvent(newObj)
		},
	})

	stopCh := make(chan struct{})
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigCh
		slog.Info("Shutting down gracefully...")
		c.queue.ShutDown()
		close(stopCh)
	}()

	go wait.Until(c.runWorker, time.Second, stopCh)
	go factory.Start(stopCh)

	slog.Info("Waiting for cache sync...")
	if !cache.WaitForCacheSync(stopCh, secretInformer.HasSynced, configMapInformer.HasSynced, deploymentInformer.HasSynced) {
		return
	}

	slog.Info("Reloader is active. Perfect sync enabled.")
	<-stopCh
}

func getSecretHash(s *v1.Secret) string {
	keys := make([]string, 0, len(s.Data))
	for k := range s.Data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha1.New()
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write(s.Data[k])
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func getConfigMapHash(cm *v1.ConfigMap) string {
	keys := make([]string, 0, len(cm.Data))
	for k := range cm.Data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha1.New()
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write([]byte(cm.Data[k]))
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func (c *Controller) runWorker() {
	for c.processNextItem() {
	}
}

func (c *Controller) processNextItem() bool {
	key, quit := c.queue.Get()
	if quit {
		return false
	}
	defer c.queue.Done(key)

	err := c.syncDeployment(key)
	if err == nil {
		c.queue.Forget(key)
		return true
	}

	runtime.HandleError(fmt.Errorf("error syncing deployment %v: %v", key, err))
	c.queue.AddRateLimited(key)
	return true
}

func (c *Controller) syncDeployment(key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return err
	}

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		deploy, err := c.clientset.AppsV1().Deployments(namespace).Get(context.TODO(), name, metav1.GetOptions{})
		if err != nil {
			return err
		}

		if deploy.Spec.Template.Annotations == nil {
			deploy.Spec.Template.Annotations = make(map[string]string)
		}

		// Update hashes for ALL resources used by this deployment
		// 1. Env/EnvFrom
		for _, container := range deploy.Spec.Template.Spec.Containers {
			for _, env := range container.Env {
				if env.ValueFrom != nil && env.ValueFrom.SecretKeyRef != nil {
					sName := env.ValueFrom.SecretKeyRef.Name
					if sObj, exists, _ := c.secretInformer.GetStore().GetByKey(deploy.Namespace + "/" + sName); exists {
						deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/Secret-%s-hash", sName)] = getSecretHash(sObj.(*v1.Secret))
					}
				}
				if env.ValueFrom != nil && env.ValueFrom.ConfigMapKeyRef != nil {
					cmName := env.ValueFrom.ConfigMapKeyRef.Name
					if cmObj, exists, _ := c.configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
						deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/ConfigMap-%s-hash", cmName)] = getConfigMapHash(cmObj.(*v1.ConfigMap))
					}
				}
			}
			for _, envFrom := range container.EnvFrom {
				if envFrom.SecretRef != nil {
					sName := envFrom.SecretRef.Name
					if sObj, exists, _ := c.secretInformer.GetStore().GetByKey(deploy.Namespace + "/" + sName); exists {
						deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/Secret-%s-hash", sName)] = getSecretHash(sObj.(*v1.Secret))
					}
				}
				if envFrom.ConfigMapRef != nil {
					cmName := envFrom.ConfigMapRef.Name
					if cmObj, exists, _ := c.configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
						deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/ConfigMap-%s-hash", cmName)] = getConfigMapHash(cmObj.(*v1.ConfigMap))
					}
				}
			}
		}
		// 2. Volumes
		for _, vol := range deploy.Spec.Template.Spec.Volumes {
			if vol.Secret != nil {
				sName := vol.Secret.SecretName
				if sObj, exists, _ := c.secretInformer.GetStore().GetByKey(deploy.Namespace + "/" + sName); exists {
					deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/Secret-%s-hash", sName)] = getSecretHash(sObj.(*v1.Secret))
				}
			}
			if vol.ConfigMap != nil {
				cmName := vol.ConfigMap.Name
				if cmObj, exists, _ := c.configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
					deploy.Spec.Template.Annotations[fmt.Sprintf("reloader.lucentic.com/ConfigMap-%s-hash", cmName)] = getConfigMapHash(cmObj.(*v1.ConfigMap))
				}
			}
		}

		deploy.Spec.Template.Annotations["reloader.lucentic.com/restartedAt"] = time.Now().Format(time.RFC3339)

		slog.Info("Worker: Syncing and updating hashes", "deployment", key)
		_, err = c.clientset.AppsV1().Deployments(namespace).Update(context.TODO(), deploy, metav1.UpdateOptions{})
		return err
	})
}

func isUsingResource(deploy *appsv1.Deployment, resourceName string, resourceType string) bool {
	for _, container := range deploy.Spec.Template.Spec.Containers {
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
		for _, envFrom := range container.EnvFrom {
			if resourceType == "Secret" && envFrom.SecretRef != nil && envFrom.SecretRef.Name == resourceName {
				return true
			}
			if resourceType == "ConfigMap" && envFrom.ConfigMapRef != nil && envFrom.ConfigMapRef.Name == resourceName {
				return true
			}
		}
	}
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
