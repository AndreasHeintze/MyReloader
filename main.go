package main

import (
	"context"
	"crypto/sha256"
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
	"k8s.io/apimachinery/pkg/api/errors"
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

// ResourceType provides type safety for our resources
type ResourceType string

const (
	Secret    ResourceType = "Secret"
	ConfigMap ResourceType = "ConfigMap"

	AnnotationAuto   = "reloader.heintze.se/auto"
	AnnotationPrefix = "reloader.heintze.se"
)

type Controller struct {
	clientset          *kubernetes.Clientset
	deploymentInformer cache.SharedIndexInformer
	secretInformer     cache.SharedIndexInformer
	configMapInformer  cache.SharedIndexInformer
	queue              workqueue.TypedRateLimitingInterface[string]
}

func main() {
	defer runtime.HandleCrash()

	logLevel := slog.LevelInfo
	if os.Getenv("DEBUG") == "true" {
		logLevel = slog.LevelDebug
	}

	opts := &slog.HandlerOptions{
		Level: logLevel,
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, opts))
	slog.SetDefault(logger)

	slog.Info("Starting Reloader Controller 7.3")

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

	// 1. Handle Secret/ConfigMap events
	handleResourceEvent := func(obj interface{}, resourceType ResourceType) {
		var name, namespace string
		var dataHash string

		if resourceType == Secret {
			s := obj.(*v1.Secret)
			name, namespace = s.Name, s.Namespace
			dataHash = getSecretHash(s)
		} else {
			cm := obj.(*v1.ConfigMap)
			name, namespace = cm.Name, cm.Namespace
			dataHash = getConfigMapHash(cm)
		}

		deployments := deploymentInformer.GetStore().List()

		slog.Debug(fmt.Sprintf("[%s] Event received", resourceType), "namespace", namespace, "name", name, "cachedDeployments", len(deployments))

		for _, d := range deployments {
			deploy := d.(*appsv1.Deployment)
			if deploy.Namespace == namespace &&
				deploy.Annotations[AnnotationAuto] == "true" &&
				isUsingResource(deploy, name, resourceType) {

				annotKey := hashKey(resourceType, name)
				oldHash := deploy.Spec.Template.Annotations[annotKey]

				if oldHash != dataHash {
					key := fmt.Sprintf("%s/%s", deploy.Namespace, deploy.Name)
					c.queue.Add(key)
					slog.Info("Queueing deployment due to resource change", "deployment", key, "resource", name)
				}
			}
		}
	}

	// 2. Handle Deployment events
	handleDeploymentEvent := func(obj interface{}) {
		deploy := obj.(*appsv1.Deployment)
		
		if deploy.Annotations[AnnotationAuto] != "true" {
			return
		}

		slog.Debug(fmt.Sprintf("[%s] Event received", "Deployment"), "namespace", deploy.Namespace, "name", deploy.Name)

		needsRestart := false
		allContainers := getContainers(deploy) // Use safe helper

		LoopStart:
		for _, container := range allContainers {
			// 1. Check Env
			for _, env := range container.Env {
				if env.ValueFrom != nil {
					if env.ValueFrom.SecretKeyRef != nil {
						sName := env.ValueFrom.SecretKeyRef.Name
						if sObj, exists, _ := secretInformer.GetStore().GetByKey(deploy.Namespace + "/" + sName); exists {
							if getSecretHash(sObj.(*v1.Secret)) != deploy.Spec.Template.Annotations[hashKey(Secret, sName)] {
								needsRestart = true
								break LoopStart
							}
						}
					}
					if env.ValueFrom.ConfigMapKeyRef != nil {
						cmName := env.ValueFrom.ConfigMapKeyRef.Name
						if cmObj, exists, _ := configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
							if getConfigMapHash(cmObj.(*v1.ConfigMap)) != deploy.Spec.Template.Annotations[hashKey(ConfigMap, cmName)] {
								needsRestart = true
								break LoopStart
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
						if getSecretHash(sObj.(*v1.Secret)) != deploy.Spec.Template.Annotations[hashKey(Secret, sName)] {
							needsRestart = true
							break LoopStart
						}
					}
				}
				if envFrom.ConfigMapRef != nil {
					cmName := envFrom.ConfigMapRef.Name
					if cmObj, exists, _ := configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
						if getConfigMapHash(cmObj.(*v1.ConfigMap)) != deploy.Spec.Template.Annotations[hashKey(ConfigMap, cmName)] {
							needsRestart = true
							break LoopStart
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
						if getSecretHash(sObj.(*v1.Secret)) != deploy.Spec.Template.Annotations[hashKey(Secret, sName)] {
							needsRestart = true
							break
						}
					}
				}
				if vol.ConfigMap != nil {
					cmName := vol.ConfigMap.Name
					if cmObj, exists, _ := configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
						if getConfigMapHash(cmObj.(*v1.ConfigMap)) != deploy.Spec.Template.Annotations[hashKey(ConfigMap, cmName)] {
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
			slog.Info("Queueing deployment due to outdated hashes (Startup check)", "deployment", key)
		}
	}

	secretInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			handleResourceEvent(obj, Secret)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			if oldObj.(*v1.Secret).ResourceVersion == newObj.(*v1.Secret).ResourceVersion {
				return
			}
			handleResourceEvent(newObj, Secret)
		},
	})

	configMapInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			handleResourceEvent(obj, ConfigMap)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			if oldObj.(*v1.ConfigMap).ResourceVersion == newObj.(*v1.ConfigMap).ResourceVersion {
				return
			}
			handleResourceEvent(newObj, ConfigMap)
		},
	})

	deploymentInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			handleDeploymentEvent(obj)
		},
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

	go factory.Start(stopCh)

	slog.Info("Waiting for cache sync...")
	if !cache.WaitForCacheSync(stopCh, secretInformer.HasSynced, configMapInformer.HasSynced, deploymentInformer.HasSynced) {
		return
	}

	go wait.Until(c.runWorker, time.Second, stopCh)

	slog.Info("Reloader is active. Monitoring for changes.")
	<-stopCh
}

func hashKey(resourceType ResourceType, name string) string {
	return fmt.Sprintf("%s/%s-%s-hash", AnnotationPrefix, resourceType, name)
}

func getContainers(deploy *appsv1.Deployment) []v1.Container {
	// Create a fresh slice to avoid modifying the original
	c := make([]v1.Container, 0, len(deploy.Spec.Template.Spec.Containers)+len(deploy.Spec.Template.Spec.InitContainers))
	c = append(c, deploy.Spec.Template.Spec.Containers...)
	c = append(c, deploy.Spec.Template.Spec.InitContainers...)
	return c
}

func getSecretHash(s *v1.Secret) string {
	keys := make([]string, 0, len(s.Data))
	for k := range s.Data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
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
	h := sha256.New()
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
		// New context per iteration to avoid timeout across retries (Point 1 of latest feedback)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		deploy, err := c.clientset.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if errors.IsNotFound(err) {
				slog.Info("Deployment no longer exists, skipping", "key", key)
				return nil
			}
			return err
		}

		if deploy.Spec.Template.Annotations == nil {
			deploy.Spec.Template.Annotations = make(map[string]string)
		}

		hasChanged := false
		allContainers := getContainers(deploy)

		// 1. Env & EnvFrom
		for _, container := range allContainers {
			for _, env := range container.Env {
				if env.ValueFrom != nil {
					if env.ValueFrom.SecretKeyRef != nil {
						sName := env.ValueFrom.SecretKeyRef.Name
						if sObj, exists, _ := c.secretInformer.GetStore().GetByKey(deploy.Namespace + "/" + sName); exists {
							newHash := getSecretHash(sObj.(*v1.Secret))
							annotKey := hashKey(Secret, sName)
							if deploy.Spec.Template.Annotations[annotKey] != newHash {
								deploy.Spec.Template.Annotations[annotKey] = newHash
								hasChanged = true
							}
						}
					}
					if env.ValueFrom.ConfigMapKeyRef != nil {
						cmName := env.ValueFrom.ConfigMapKeyRef.Name
						if cmObj, exists, _ := c.configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
							newHash := getConfigMapHash(cmObj.(*v1.ConfigMap))
							annotKey := hashKey(ConfigMap, cmName)
							if deploy.Spec.Template.Annotations[annotKey] != newHash {
								deploy.Spec.Template.Annotations[annotKey] = newHash
								hasChanged = true
							}
						}
					}
				}
			}
			for _, envFrom := range container.EnvFrom {
				if envFrom.SecretRef != nil {
					sName := envFrom.SecretRef.Name
					if sObj, exists, _ := c.secretInformer.GetStore().GetByKey(deploy.Namespace + "/" + sName); exists {
						newHash := getSecretHash(sObj.(*v1.Secret))
						annotKey := hashKey(Secret, sName)
						if deploy.Spec.Template.Annotations[annotKey] != newHash {
							deploy.Spec.Template.Annotations[annotKey] = newHash
							hasChanged = true
						}
					}
				}
				if envFrom.ConfigMapRef != nil {
					cmName := envFrom.ConfigMapRef.Name
					if cmObj, exists, _ := c.configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
						newHash := getConfigMapHash(cmObj.(*v1.ConfigMap))
						annotKey := hashKey(ConfigMap, cmName)
						if deploy.Spec.Template.Annotations[annotKey] != newHash {
							deploy.Spec.Template.Annotations[annotKey] = newHash
							hasChanged = true
						}
					}
				}
			}
		}

		// 2. Volumes
		for _, vol := range deploy.Spec.Template.Spec.Volumes {
			if vol.Secret != nil {
				sName := vol.Secret.SecretName
				if sObj, exists, _ := c.secretInformer.GetStore().GetByKey(deploy.Namespace + "/" + sName); exists {
					newHash := getSecretHash(sObj.(*v1.Secret))
					annotKey := hashKey(Secret, sName)
					if deploy.Spec.Template.Annotations[annotKey] != newHash {
						deploy.Spec.Template.Annotations[annotKey] = newHash
						hasChanged = true
					}
				}
			}
			if vol.ConfigMap != nil {
				cmName := vol.ConfigMap.Name
				if cmObj, exists, _ := c.configMapInformer.GetStore().GetByKey(deploy.Namespace + "/" + cmName); exists {
					newHash := getConfigMapHash(cmObj.(*v1.ConfigMap))
					annotKey := hashKey(ConfigMap, cmName)
					if deploy.Spec.Template.Annotations[annotKey] != newHash {
						deploy.Spec.Template.Annotations[annotKey] = newHash
						hasChanged = true
					}
				}
			}
		}

		if hasChanged {
			deploy.Spec.Template.Annotations[AnnotationPrefix+"/restartedAt"] = time.Now().Format(time.RFC3339)
			slog.Info("Worker: Syncing and updating hashes", "deployment", key)
			_, err = c.clientset.AppsV1().Deployments(namespace).Update(ctx, deploy, metav1.UpdateOptions{})
			return err
		}

		slog.Debug("Worker: No changes detected", "deployment", key)
		return nil
	})
}

func isUsingResource(deploy *appsv1.Deployment, resourceName string, resourceType ResourceType) bool {
	allContainers := getContainers(deploy)
	for _, container := range allContainers {
		for _, env := range container.Env {
			if env.ValueFrom != nil {
				if resourceType == Secret && env.ValueFrom.SecretKeyRef != nil && env.ValueFrom.SecretKeyRef.Name == resourceName {
					return true
				}
				if resourceType == ConfigMap && env.ValueFrom.ConfigMapKeyRef != nil && env.ValueFrom.ConfigMapKeyRef.Name == resourceName {
					return true
				}
			}
		}
		for _, envFrom := range container.EnvFrom {
			if resourceType == Secret && envFrom.SecretRef != nil && envFrom.SecretRef.Name == resourceName {
				return true
			}
			if resourceType == ConfigMap && envFrom.ConfigMapRef != nil && envFrom.ConfigMapRef.Name == resourceName {
				return true
			}
		}
	}
	for _, vol := range deploy.Spec.Template.Spec.Volumes {
		if resourceType == Secret && vol.Secret != nil && vol.Secret.SecretName == resourceName {
			return true
		}
		if resourceType == ConfigMap && vol.ConfigMap != nil && vol.ConfigMap.Name == resourceName {
			return true
		}
	}
	return false
}
