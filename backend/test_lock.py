# -*- coding: utf-8 -*-
import redis
import time
import uuid
import threading
from fakeredis import FakeRedis


class RedisClient:
    """Redis连接客户端"""
    _instance = None

    def __new__(cls, *args, **kwargs):
        """单例模式"""
        if not cls._instance:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        """初始化Redis连接"""
        if not hasattr(self, 'conn'):
            self.conn = FakeRedis(
                decode_responses=True
            )


class DistributedLock:
    """分布式锁组件，支持悲观锁和乐观锁"""

    def __init__(self, lock_type='pessimistic', expire_time=30, retry_times=3, retry_interval=0.5):
        """
        初始化分布式锁
        :param lock_type: 锁类型，'pessimistic'（悲观锁）或 'optimistic'（乐观锁）
        :param expire_time: 锁的过期时间，单位：秒
        :param retry_times: 获取锁失败后的重试次数
        :param retry_interval: 重试间隔时间，单位：秒
        """
        self.lock_type = lock_type
        self.expire_time = expire_time
        self.retry_times = retry_times
        self.retry_interval = retry_interval
        self.redis_client = RedisClient().conn
        self.lock_key = None
        self.lock_value = None  # 用于悲观锁的唯一标识
        self.version_key = None  # 用于乐观锁的版本号键

    def __enter__(self):
        """上下文管理器进入方法"""
        if self.lock_type == 'pessimistic':
            return self._acquire_pessimistic_lock()
        elif self.lock_type == 'optimistic':
            return self._acquire_optimistic_lock()
        else:
            raise ValueError(f"不支持的锁类型: {self.lock_type}")

    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器退出方法"""
        if self.lock_type == 'pessimistic':
            self._release_pessimistic_lock()
        # 乐观锁不需要主动释放

    def _acquire_pessimistic_lock(self):
        """获取悲观锁"""
        for _ in range(self.retry_times):
            self.lock_value = str(uuid.uuid4())
            # 使用SETNX命令获取锁，并设置过期时间
            result = self.redis_client.set(self.lock_key, self.lock_value, ex=self.expire_time, nx=True)
            if result:
                return True
            time.sleep(self.retry_interval)
        return False

    def _release_pessimistic_lock(self):
        """释放悲观锁，使用事务保证原子性"""
        pipe = self.redis_client.pipeline()
        while True:
            try:
                pipe.watch(self.lock_key)
                value = pipe.get(self.lock_key)
                if value == self.lock_value:
                    pipe.multi()
                    pipe.delete(self.lock_key)
                    pipe.execute()
                break
            except redis.WatchError:
                continue
            finally:
                pipe.reset()

    def _acquire_optimistic_lock(self):
        """获取乐观锁，实际上是获取当前版本号"""
        version = self.redis_client.get(self.version_key)
        if version is None:
            # 如果版本号不存在，初始化版本号为0
            self.redis_client.set(self.version_key, 0)
            return 0
        return int(version)

    def update_with_optimistic_lock(self, update_func):
        """
        使用乐观锁执行更新操作
        :param update_func: 更新函数，需要接收当前版本号作为参数，并返回是否更新成功
        :return: 是否更新成功
        """
        if self.lock_type != 'optimistic':
            raise ValueError("该方法仅适用于乐观锁")

        for _ in range(self.retry_times):
            current_version = self._acquire_optimistic_lock()
            # 执行更新操作
            success = update_func(current_version)
            if success:
                # 更新版本号
                self.redis_client.incr(self.version_key)
                return True
            time.sleep(self.retry_interval)
        return False

    def set_lock_key(self, key):
        """设置锁的键"""
        self.lock_key = key
        if self.lock_type == 'optimistic':
            self.version_key = f"{key}_version"


def distributed_lock(lock_type='pessimistic', expire_time=30, retry_times=3, retry_interval=0.5):
    """
    分布式锁装饰器
    :param lock_type: 锁类型，'pessimistic'（悲观锁）或 'optimistic'（乐观锁）
    :param expire_time: 锁的过期时间，单位：秒
    :param retry_times: 获取锁失败后的重试次数
    :param retry_interval: 重试间隔时间，单位：秒
    :return: 装饰器
    """
    def decorator(func):
        def wrapper(*args, **kwargs):
            # 生成锁的键，使用函数名和参数作为键的一部分
            lock_key = f"lock:{func.__name__}:{str(args)}:{str(kwargs)}"
            lock = DistributedLock(lock_type, expire_time, retry_times, retry_interval)
            lock.set_lock_key(lock_key)
            
            if lock_type == 'pessimistic':
                with lock:
                    return func(*args, **kwargs)
            elif lock_type == 'optimistic':
                # 乐观锁需要手动处理版本号
                def update_func(current_version):
                    # 将当前版本号传递给被装饰的函数
                    kwargs['current_version'] = current_version
                    return func(*args, **kwargs)
                return lock.update_with_optimistic_lock(update_func)
            else:
                raise ValueError(f"不支持的锁类型: {lock_type}")
        return wrapper
    return decorator


def test_pessimistic_lock():
    """测试悲观锁"""
    print("Testing pessimistic lock...")
    
    # 创建两个锁实例
    lock1 = DistributedLock(lock_type='pessimistic', expire_time=5)
    lock1.set_lock_key('test_pessimistic_lock')
    
    lock2 = DistributedLock(lock_type='pessimistic', expire_time=5)
    lock2.set_lock_key('test_pessimistic_lock')
    
    # 锁1获取锁
    result = lock1._acquire_pessimistic_lock()
    print(f"Lock 1 acquire: {result}")
    
    # 锁2尝试获取同一个锁，应该失败
    result = lock2._acquire_pessimistic_lock()
    print(f"Lock 2 acquire: {result}")
    
    # 锁1释放锁
    lock1._release_pessimistic_lock()
    print("Lock 1 released")
    
    # 锁2再次尝试获取锁，应该成功
    result = lock2._acquire_pessimistic_lock()
    print(f"Lock 2 acquire after release: {result}")
    
    # 锁2释放锁
    lock2._release_pessimistic_lock()
    print("Lock 2 released")
    
    print("Pessimistic lock test completed")


def test_optimistic_lock():
    """测试乐观锁"""
    print("\nTesting optimistic lock...")
    
    lock = DistributedLock(lock_type='optimistic', expire_time=5)
    lock.set_lock_key('test_optimistic_lock')
    
    # 获取当前版本号
    current_version = lock._acquire_optimistic_lock()
    print(f"Current version: {current_version}")
    
    # 模拟更新操作
    def update_func(version):
        print(f"Update func called with version: {version}")
        # 检查版本号是否一致
        if version == current_version:
            # 执行更新操作
            print("Update successful")
            return True
        return False
    
    result = lock.update_with_optimistic_lock(update_func)
    print(f"Update result: {result}")
    
    # 再次获取版本号，应该增加1
    new_version = lock._acquire_optimistic_lock()
    print(f"New version: {new_version}")
    
    print("Optimistic lock test completed")


def test_pessimistic_lock_decorator():
    """测试悲观锁装饰器"""
    print("\nTesting pessimistic lock decorator...")
    
    counter = 0
    
    @distributed_lock(lock_type='pessimistic', expire_time=5)
    def increment():
        nonlocal counter
        temp = counter
        time.sleep(0.1)  # 模拟耗时操作
        counter = temp + 1
    
    # 创建多个线程同时执行increment函数
    threads = []
    for _ in range(10):
        t = threading.Thread(target=increment)
        threads.append(t)
        t.start()
    
    # 等待所有线程完成
    for t in threads:
        t.join()
    
    # 由于使用了悲观锁，counter应该等于10
    print(f"Counter value: {counter}")
    print("Pessimistic lock decorator test completed")


def test_optimistic_lock_decorator():
    """测试乐观锁装饰器"""
    print("\nTesting optimistic lock decorator...")
    
    counter = 0
    cv = 0
    
    @distributed_lock(lock_type='optimistic', expire_time=5)
    def increment_with_version(current_version):
        nonlocal counter
        nonlocal cv
        # 检查版本号是否一致
        if cv == current_version:
            temp = counter
            time.sleep(0.1)  # 模拟耗时操作
            counter = temp + 1
            cv += 1
            return True
        return False
    
    # 创建多个线程同时执行increment_with_version函数
    threads = []
    for _ in range(10):
        t = threading.Thread(target=increment_with_version)
        threads.append(t)
        t.start()
    
    # 等待所有线程完成
    for t in threads:
        t.join()
    
    # 由于使用了乐观锁，counter应该等于10
    print(f"Counter value: {counter}")
    print("Optimistic lock decorator test completed")


if __name__ == '__main__':
    # 确保Redis服务器正在运行
    try:
        redis_client = RedisClient().conn
        redis_client.ping()
        print("Redis connection successful")
    except Exception as e:
        print(f"Redis connection failed: {e}")
        exit(1)
    
    test_pessimistic_lock()
    test_optimistic_lock()
    test_pessimistic_lock_decorator()
    test_optimistic_lock_decorator()
    print("\nAll tests completed")