# -*- coding: utf-8 -*-
import os
import django
import unittest
import time
import threading

# Initialize Django environment
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "open-cmdb.settings")
django.setup()

from backend.utils.distributed_lock import DistributedLock, distributed_lock
from django.conf import settings


class TestDistributedLock(unittest.TestCase):
    """分布式锁测试类"""

    def setUp(self):
        """测试前的准备工作"""
        self.pessimistic_lock = DistributedLock(lock_type='pessimistic', expire_time=10)
        self.pessimistic_lock.set_lock_key('test_pessimistic_lock')
        
        self.optimistic_lock = DistributedLock(lock_type='optimistic', expire_time=10)
        self.optimistic_lock.set_lock_key('test_optimistic_lock')

    def test_pessimistic_lock_acquire_release(self):
        """测试悲观锁的获取和释放"""
        # 获取锁
        result = self.pessimistic_lock._acquire_pessimistic_lock()
        self.assertTrue(result)
        
        # 尝试再次获取同一个锁，应该失败
        another_lock = DistributedLock(lock_type='pessimistic', expire_time=10)
        another_lock.set_lock_key('test_pessimistic_lock')
        result = another_lock._acquire_pessimistic_lock()
        self.assertFalse(result)
        
        # 释放锁
        self.pessimistic_lock._release_pessimistic_lock()
        
        # 再次尝试获取锁，应该成功
        result = another_lock._acquire_pessimistic_lock()
        self.assertTrue(result)
        another_lock._release_pessimistic_lock()

    def test_pessimistic_lock_context_manager(self):
        """测试悲观锁的上下文管理器"""
        with self.pessimistic_lock:
            # 在上下文管理器中，锁应该是被获取的状态
            another_lock = DistributedLock(lock_type='pessimistic', expire_time=2)
            another_lock.set_lock_key('test_pessimistic_lock')
            result = another_lock._acquire_pessimistic_lock()
            self.assertFalse(result)
        
        # 上下文管理器结束后，锁应该被释放
        result = another_lock._acquire_pessimistic_lock()
        self.assertTrue(result)
        another_lock._release_pessimistic_lock()

    def test_optimistic_lock(self):
        """测试乐观锁"""
        # 获取当前版本号
        current_version = self.optimistic_lock._acquire_optimistic_lock()
        self.assertEqual(current_version, 0)
        
        # 模拟更新操作
        def update_func(version):
            # 检查版本号是否一致
            if version == current_version:
                # 执行更新操作
                return True
            return False
        
        result = self.optimistic_lock.update_with_optimistic_lock(update_func)
        self.assertTrue(result)
        
        # 再次获取版本号，应该增加1
        new_version = self.optimistic_lock._acquire_optimistic_lock()
        self.assertEqual(new_version, 1)

    def test_lock_decorator_pessimistic(self):
        """测试悲观锁装饰器"""
        counter = 0
        lock_key = 'test_decorator_pessimistic'
        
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
        self.assertEqual(counter, 10)

    def test_lock_decorator_optimistic(self):
        """测试乐观锁装饰器"""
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
        self.assertEqual(counter, 10)


if __name__ == '__main__':
    unittest.main()