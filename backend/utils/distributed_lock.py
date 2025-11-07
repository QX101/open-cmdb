# -*- coding: utf-8 -*-
import redis
import time
import uuid
from django.conf import settings
from functools import wraps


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
            self.conn = redis.Redis(
                host=settings.REDIS_HOST,
                port=settings.REDIS_PORT,
                db=settings.REDIS_DB,
                password=settings.REDIS_PASSWORD,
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
        """释放悲观锁，使用Lua脚本保证原子性"""
        lua_script = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            return redis.call('DEL', KEYS[1])
        else
            return 0
        end
        """
        self.redis_client.eval(lua_script, 1, self.lock_key, self.lock_value)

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
        @wraps(func)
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