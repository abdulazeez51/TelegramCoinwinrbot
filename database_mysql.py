"""
MySQL Database Implementation for CoinWinRBot - COMPLETE & FIXED
100% feature parity with SQLite + all missing methods
"""

import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
import mysql.connector
from mysql.connector import pooling, Error

logger = logging.getLogger(__name__)


class MySQLDatabase:
    """MySQL database with complete feature set and connection pooling"""
    
    # MySQL connector pool size limits
    MIN_POOL_SIZE = 1
    MAX_POOL_SIZE = 32
    
    def __init__(self, host: str, port: int, user: str, password: str, 
                 database: str, pool_size: int = 20):
        """Initialize MySQL connection pool"""
        
        # Validate and auto-correct pool size
        original_pool_size = pool_size
        pool_size = max(self.MIN_POOL_SIZE, min(pool_size, self.MAX_POOL_SIZE))
        
        if original_pool_size != pool_size:
            logger.warning(
                f"⚠️ Pool size {original_pool_size} adjusted to {pool_size} "
                f"(valid range: {self.MIN_POOL_SIZE}-{self.MAX_POOL_SIZE})"
            )
        
        self.pool_config = {
            'host': host,
            'port': port,
            'user': user,
            'password': password,
            'database': database,
            'pool_name': 'coinwinr_pool',
            'pool_size': pool_size,
            'pool_reset_session': True,
            'autocommit': False,
            'charset': 'utf8mb4',
            'collation': 'utf8mb4_unicode_ci',
            'connect_timeout': 10,
            'use_pure': True
        }
        self.db_type = 'mysql'
        
        try:
            logger.info(f"🔗 Creating MySQL connection pool...")
            logger.info(f"   Host: {host}:{port}")
            logger.info(f"   Database: {database}")
            logger.info(f"   Pool Size: {pool_size} connections")
            
            self.connection_pool = pooling.MySQLConnectionPool(**self.pool_config)
            logger.info(f"✅ MySQL pool created successfully")
            
            # Test connection
            test_conn = self.get_connection()
            test_conn.close()
            logger.info(f"✅ Test connection successful")
            
            # Initialize database schema
            self.init_database()
            
        except Error as e:
            logger.error(f"❌ MySQL pool creation failed: {e}")
            raise
    
    def get_connection(self):
        """Get connection from pool with retry logic"""
        max_retries = 3
        retry_delay = 1
        
        for attempt in range(max_retries):
            try:
                conn = self.connection_pool.get_connection()
                conn.ping(reconnect=True, attempts=3, delay=1)
                return conn
            except Error as e:
                if attempt < max_retries - 1:
                    logger.warning(f"Connection attempt {attempt + 1} failed, retrying...")
                    import time
                    time.sleep(retry_delay)
                else:
                    logger.error(f"Failed to get connection after {max_retries} attempts: {e}")
                    raise
    
    def init_database(self):
        """Initialize ALL database tables with complete schema"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            logger.info("🔧 Initializing complete database schema...")
            
            # Users table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id BIGINT PRIMARY KEY,
                    username VARCHAR(255),
                    first_name VARCHAR(255),
                    subscription_tier VARCHAR(50) DEFAULT 'free',
                    subscription_expires_at DATETIME,
                    daily_analyses INT DEFAULT 0,
                    last_reset_date DATE,
                    total_analyses INT DEFAULT 0,
                    joined_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    last_active DATETIME DEFAULT CURRENT_TIMESTAMP,
                    is_admin BOOLEAN DEFAULT 0,
                    is_banned BOOLEAN DEFAULT 0,
                    ban_reason TEXT,
                    banned_at DATETIME,
                    banned_by BIGINT,
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    INDEX idx_tier (subscription_tier),
                    INDEX idx_expires (subscription_expires_at),
                    INDEX idx_banned (is_banned),
                    INDEX idx_username (username)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Subscriptions table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS subscriptions (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    user_id BIGINT UNIQUE,
                    tier VARCHAR(50) DEFAULT 'free',
                    expires_at DATETIME,
                    daily_analyses INT DEFAULT 0,
                    last_reset DATETIME DEFAULT CURRENT_TIMESTAMP,
                    last_analysis_date DATETIME,
                    is_active BOOLEAN DEFAULT 1,
                    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
                    INDEX idx_tier (tier),
                    INDEX idx_expires (expires_at),
                    INDEX idx_active (is_active)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Analysis logs table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS analysis_logs (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    user_id BIGINT,
                    address VARCHAR(255),
                    address_type VARCHAR(50),
                    chain VARCHAR(50),
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    success BOOLEAN,
                    result_data TEXT,
                    metadata TEXT,
                    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
                    INDEX idx_user_time (user_id, created_at),
                    INDEX idx_timestamp (created_at),
                    INDEX idx_created_at (created_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Payment verifications table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS payment_verifications (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    user_id BIGINT NOT NULL,
                    subscription_tier VARCHAR(50) NOT NULL,
                    amount DECIMAL(10,2) NOT NULL,
                    payment_proof TEXT NOT NULL,
                    status VARCHAR(20) DEFAULT 'pending',
                    submitted_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    verified_at DATETIME,
                    verified_by BIGINT,
                    reviewed_by BIGINT,
                    reviewed_at DATETIME,
                    admin_notes TEXT,
                    notes TEXT,
                    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
                    INDEX idx_status (status),
                    INDEX idx_user (user_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Subscription history table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS subscription_history (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    user_id BIGINT NOT NULL,
                    subscription_tier VARCHAR(50) NOT NULL,
                    start_date DATETIME NOT NULL,
                    end_date DATETIME NOT NULL,
                    amount_paid DECIMAL(10,2),
                    payment_method VARCHAR(50),
                    is_active BOOLEAN DEFAULT 1,
                    cancelled_at DATETIME,
                    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
                    INDEX idx_user (user_id),
                    INDEX idx_active (is_active)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Token analysis cache table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS token_analysis_cache (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    token_address VARCHAR(255),
                    chain VARCHAR(50),
                    total_traders INT,
                    profitable_traders INT,
                    avg_win_rate DECIMAL(5,2),
                    avg_roi DECIMAL(10,2),
                    total_volume DECIMAL(20,2),
                    sentiment VARCHAR(50),
                    analyzed_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    expires_at DATETIME,
                    UNIQUE KEY uk_token_chain (token_address, chain),
                    INDEX idx_expires (expires_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Top traders cache table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS top_traders_cache (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    token_address VARCHAR(255),
                    chain VARCHAR(50),
                    wallet_address VARCHAR(255),
                    `rank` INT,
                    total_profit DECIMAL(20,2),
                    win_rate DECIMAL(5,2),
                    roi DECIMAL(10,2),
                    total_trades INT,
                    total_volume DECIMAL(20,2),
                    is_holder BOOLEAN,
                    analyzed_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    INDEX idx_token_chain (token_address, chain)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Wallet analysis cache table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS wallet_analysis_cache (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    wallet_address VARCHAR(255),
                    chain VARCHAR(50),
                    win_rate DECIMAL(5,2),
                    total_trades INT,
                    profitable_trades INT,
                    total_profit DECIMAL(20,2),
                    avg_trade_size DECIMAL(20,2),
                    last_trade_time DATETIME,
                    active_days INT,
                    analyzed_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    expires_at DATETIME,
                    analysis_data TEXT,
                    UNIQUE KEY uk_wallet_chain (wallet_address, chain),
                    INDEX idx_expires (expires_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Tracked wallets table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS tracked_wallets (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    user_id BIGINT NOT NULL,
                    wallet_address VARCHAR(255) NOT NULL,
                    chain VARCHAR(50) NOT NULL,
                    nickname VARCHAR(255),
                    alert_enabled BOOLEAN DEFAULT 1,
                    is_active BOOLEAN DEFAULT 1,
                    added_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    last_checked DATETIME,
                    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE,
                    UNIQUE KEY uk_user_wallet (user_id, wallet_address, chain),
                    INDEX idx_user_active (user_id, is_active)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Wallet alerts table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS wallet_alerts (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    tracked_wallet_id INT,
                    alert_type VARCHAR(50),
                    token_address VARCHAR(255),
                    is_active BOOLEAN DEFAULT 1,
                    amount DECIMAL(20,2),
                    value_usd DECIMAL(20,2),
                    tx_hash VARCHAR(255),
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    notified BOOLEAN DEFAULT 0,
                    FOREIGN KEY (tracked_wallet_id) REFERENCES tracked_wallets(id) ON DELETE CASCADE,
                    INDEX idx_tracked_wallet (tracked_wallet_id),
                    INDEX idx_notified (notified)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Token blacklist table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS token_blacklist (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    token_address VARCHAR(255) UNIQUE,
                    chain VARCHAR(50),
                    reason TEXT,
                    added_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    added_by BIGINT,
                    FOREIGN KEY (added_by) REFERENCES users(user_id) ON DELETE SET NULL,
                    INDEX idx_token (token_address),
                    INDEX idx_chain (chain)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Admin actions table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS admin_actions (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    admin_id BIGINT NOT NULL,
                    action_type VARCHAR(100) NOT NULL,
                    target_user_id BIGINT,
                    details TEXT,
                    action_timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (admin_id) REFERENCES users(user_id) ON DELETE CASCADE,
                    INDEX idx_admin (admin_id),
                    INDEX idx_action_timestamp (action_timestamp)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Admin users table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS admin_users (
                    admin_id BIGINT PRIMARY KEY,
                    username VARCHAR(255),
                    role VARCHAR(50) DEFAULT 'admin',
                    permissions TEXT,
                    added_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    added_by BIGINT,
                    is_active BOOLEAN DEFAULT 1,
                    FOREIGN KEY (admin_id) REFERENCES users(user_id) ON DELETE CASCADE,
                    INDEX idx_active (is_active)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Broadcast messages table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS broadcast_messages (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    message TEXT,
                    sent_by BIGINT,
                    sent_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    target_tier VARCHAR(50),
                    total_users INT,
                    successful INT DEFAULT 0,
                    failed INT DEFAULT 0,
                    status VARCHAR(20) DEFAULT 'pending',
                    FOREIGN KEY (sent_by) REFERENCES admin_users(admin_id) ON DELETE SET NULL,
                    INDEX idx_status (status),
                    INDEX idx_sent_at (sent_at)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # Performance stats table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS performance_stats (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    date DATE UNIQUE,
                    total_analyses INT DEFAULT 0,
                    total_users INT DEFAULT 0,
                    active_users INT DEFAULT 0,
                    new_users INT DEFAULT 0,
                    revenue DECIMAL(10,2) DEFAULT 0,
                    token_analyses INT DEFAULT 0,
                    wallet_analyses INT DEFAULT 0,
                    INDEX idx_date (date)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            # System stats table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS system_stats (
                    id INT PRIMARY KEY AUTO_INCREMENT,
                    date DATE UNIQUE NOT NULL,
                    total_users INT DEFAULT 0,
                    active_users INT DEFAULT 0,
                    total_analyses INT DEFAULT 0,
                    revenue DECIMAL(10,2) DEFAULT 0,
                    new_subscriptions INT DEFAULT 0,
                    cabal_detections INT DEFAULT 0,
                    INDEX idx_date (date)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
            
            conn.commit()
            logger.info("✅ MySQL database schema initialized successfully")
            
            # Show table count
            cursor.execute("SHOW TABLES")
            tables = cursor.fetchall()
            logger.info(f"📊 Total tables: {len(tables)}")
            
        except Error as e:
            logger.error(f"❌ Schema initialization failed: {e}")
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()
    
    # ========================================================================
    # USER MANAGEMENT - ALL METHODS
    # ========================================================================
    
    def register_user(self, user_id: int, username: str, first_name: str):
        """Register or update user"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("SELECT user_id FROM users WHERE user_id = %s", (user_id,))
            exists = cursor.fetchone()
            
            if exists:
                cursor.execute("""
                    UPDATE users 
                    SET username = %s, first_name = %s, last_active = NOW()
                    WHERE user_id = %s
                """, (username, first_name, user_id))
            else:
                cursor.execute("""
                    INSERT INTO users 
                    (user_id, username, first_name, subscription_tier, daily_analyses, 
                     last_reset_date, total_analyses)
                    VALUES (%s, %s, %s, 'free', 0, CURDATE(), 0)
                """, (user_id, username, first_name))
            
            conn.commit()
            logger.debug(f"✅ {'Updated' if exists else 'Registered'} user {user_id}")
            
        except Error as e:
            logger.error(f"Register user error: {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    
    def get_user(self, user_id: int) -> Optional[Dict]:
        """Get user information"""
        conn = self.get_connection()
        cursor = conn.cursor(dictionary=True)
        
        try:
            cursor.execute("SELECT * FROM users WHERE user_id = %s", (user_id,))
            return cursor.fetchone()
        except Error as e:
            logger.error(f"Get user error: {e}")
            return None
        finally:
            cursor.close()
            conn.close()
    
    def get_user_by_username(self, username: str) -> Optional[Dict]:
        """Get user by username - MISSING METHOD ADDED"""
        conn = self.get_connection()
        cursor = conn.cursor(dictionary=True)
        
        try:
            cursor.execute("SELECT * FROM users WHERE username = %s", (username,))
            return cursor.fetchone()
        except Error as e:
            logger.error(f"Get user by username error: {e}")
            return None
        finally:
            cursor.close()
            conn.close()
    
    def is_admin(self, user_id: int) -> bool:
        """Check if user is admin"""
        user = self.get_user(user_id)
        return user and user.get('is_admin', 0) == 1
    
    def set_admin(self, user_id: int, is_admin: bool = True):
        """Set user admin status"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                UPDATE users SET is_admin = %s WHERE user_id = %s
            """, (1 if is_admin else 0, user_id))
            conn.commit()
        except Error as e:
            logger.error(f"Set admin error: {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    
    def ban_user(self, user_id: int, reason: str, banned_by: int):
        """Ban a user - MISSING METHOD ADDED"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                UPDATE users 
                SET is_banned = 1, ban_reason = %s, banned_at = NOW(), banned_by = %s
                WHERE user_id = %s
            """, (reason, banned_by, user_id))
            conn.commit()
            logger.info(f"✅ Banned user {user_id}")
        except Error as e:
            logger.error(f"Ban user error: {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    
    def unban_user(self, user_id: int):
        """Unban a user - MISSING METHOD ADDED"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                UPDATE users 
                SET is_banned = 0, ban_reason = NULL, banned_at = NULL, banned_by = NULL
                WHERE user_id = %s
            """, (user_id,))
            conn.commit()
            logger.info(f"✅ Unbanned user {user_id}")
        except Error as e:
            logger.error(f"Unban user error: {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    
    def update_last_active(self, user_id: int):
        """Update user's last active timestamp"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                UPDATE users SET last_active = NOW() WHERE user_id = %s
            """, (user_id,))
            conn.commit()
        except Error as e:
            logger.error(f"Update last active error: {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    
    def get_all_user_ids(self, tier: Optional[str] = None) -> List[int]:
        """Get all user IDs, optionally filtered by tier - MISSING METHOD ADDED"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            if tier:
                cursor.execute("""
                    SELECT user_id FROM users 
                    WHERE subscription_tier = %s AND is_banned = 0
                """, (tier,))
            else:
                cursor.execute("SELECT user_id FROM users WHERE is_banned = 0")
            
            return [row[0] for row in cursor.fetchall()]
        except Error as e:
            logger.error(f"Get all user IDs error: {e}")
            return []
        finally:
            cursor.close()
            conn.close()
    
    # ========================================================================
    # SUBSCRIPTION MANAGEMENT - COMPLETE
    # ========================================================================
    
    def get_user_subscription(self, user_id: int) -> Dict:
        """Get user subscription details"""
        conn = self.get_connection()
        cursor = conn.cursor(dictionary=True)
        
        try:
            # Reset daily counter if new day
            cursor.execute("""
                UPDATE users 
                SET daily_analyses = 0, last_reset_date = CURDATE()
                WHERE user_id = %s 
                AND (last_reset_date IS NULL OR last_reset_date < CURDATE())
            """, (user_id,))
            
            cursor.execute("""
                SELECT 
                    subscription_tier as tier,
                    subscription_expires_at as expires_at,
                    daily_analyses,
                    CASE 
                        WHEN subscription_tier = 'free' THEN 5
                        WHEN subscription_tier = 'basic_weekly' THEN 10
                        WHEN subscription_tier = 'basic_monthly' THEN 15
                        WHEN subscription_tier = 'premium_weekly' THEN -1
                        WHEN subscription_tier = 'premium_monthly' THEN -1
                        ELSE 5
                    END as daily_limit,
                    CASE
                        WHEN subscription_tier = 'free' THEN 1
                        WHEN subscription_expires_at IS NULL AND subscription_tier != 'free' THEN 0
                        WHEN subscription_expires_at > NOW() THEN 1
                        ELSE 0
                    END as is_active,
                    last_reset_date as last_reset
                FROM users
                WHERE user_id = %s
            """, (user_id,))
            
            row = cursor.fetchone()
            conn.commit()
            
            if row:
                return dict(row)
            
            return {
                'tier': 'free',
                'expires_at': None,
                'daily_analyses': 0,
                'daily_limit': 5,
                'is_active': True,
                'last_reset': datetime.now().isoformat()
            }
            
        except Error as e:
            logger.error(f"Get subscription error: {e}")
            return {
                'tier': 'free',
                'expires_at': None,
                'daily_analyses': 0,
                'daily_limit': 5,
                'is_active': True,
                'last_reset': datetime.now().isoformat()
            }
        finally:
            cursor.close()
            conn.close()
    
    def get_user_daily_usage(self, user_id: int) -> Dict:
        """Get detailed daily usage information"""
        subscription = self.get_user_subscription(user_id)
        
        daily_limit = subscription['daily_limit']
        daily_analyses = subscription['daily_analyses']
        
        if daily_limit == -1:
            remaining = -1
        else:
            remaining = max(0, daily_limit - daily_analyses)
        
        return {
            'tier': subscription['tier'],
            'daily_analyses': daily_analyses,
            'daily_limit': daily_limit,
            'remaining': remaining,
            'is_active': subscription['is_active'],
            'reset_in_hours': 24,
            'last_reset': subscription.get('last_reset')
        }
    
    def increment_daily_analyses(self, user_id: int, count: int = 1):
        """Increment daily analysis counter"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                UPDATE users 
                SET daily_analyses = daily_analyses + %s,
                    total_analyses = total_analyses + %s
                WHERE user_id = %s
            """, (count, count, user_id))
            
            conn.commit()
            
        except Error as e:
            logger.error(f"Increment analyses error: {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    
    def increment_analysis_count(self, user_id: int, count: int = 1):
        """Alias for increment_daily_analyses"""
        self.increment_daily_analyses(user_id, count)
    
    def update_subscription(self, user_id: int, tier: str, duration_days: int):
        """Update user subscription - FIXED VERSION"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            # Calculate expiration date
            if duration_days > 0:
                # Paid subscription with expiration
                cursor.execute("""
                    UPDATE users 
                    SET subscription_tier = %s,
                        subscription_expires_at = DATE_ADD(NOW(), INTERVAL %s DAY),
                        daily_analyses = 0,
                        last_reset_date = CURDATE()
                    WHERE user_id = %s
                """, (tier, duration_days, user_id))
            else:
                # Free tier or unlimited (no expiration)
                cursor.execute("""
                    UPDATE users 
                    SET subscription_tier = %s,
                        subscription_expires_at = NULL,
                        daily_analyses = 0,
                        last_reset_date = CURDATE()
                    WHERE user_id = %s
                """, (tier, user_id))
            
            # Check if update was successful
            if cursor.rowcount == 0:
                logger.warning(f"⚠️ No rows updated for user {user_id} - user may not exist")
                conn.rollback()
                return False
            
            conn.commit()
            logger.info(f"✅ Updated subscription for user {user_id} to {tier} (duration: {duration_days} days)")
            return True
            
        except Error as e:
            logger.error(f"❌ Update subscription error for user {user_id}: {e}")
            logger.error(f"   Tier: {tier}, Duration: {duration_days}")
            conn.rollback()
            return False
        finally:
            cursor.close()
            conn.close()
    # ========================================================================
    # PAYMENT VERIFICATION - COMPLETE
    # ========================================================================
    
    def submit_payment_proof(self, user_id: int, tier: str, amount: float, proof: str) -> int:
        """Submit payment proof"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                INSERT INTO payment_verifications 
                (user_id, subscription_tier, amount, payment_proof, status)
                VALUES (%s, %s, %s, %s, 'pending')
            """, (user_id, tier, amount, proof))
            
            verification_id = cursor.lastrowid
            conn.commit()
            
            logger.info(f"✅ Payment proof submitted: ID {verification_id}")
            return verification_id
            
        except Error as e:
            logger.error(f"Submit payment error: {e}")
            conn.rollback()
            return 0
        finally:
            cursor.close()
            conn.close()
    
    def get_pending_verifications(self) -> List[Dict]:
        """Get pending payment verifications"""
        conn = self.get_connection()
        cursor = conn.cursor(dictionary=True)
        
        try:
            cursor.execute("""
                SELECT 
                    pv.id, pv.user_id, u.username, u.first_name,
                    pv.subscription_tier, pv.amount, pv.payment_proof, pv.submitted_at
                FROM payment_verifications pv
                LEFT JOIN users u ON pv.user_id = u.user_id
                WHERE pv.status = 'pending'
                ORDER BY pv.submitted_at DESC
            """)
            
            return cursor.fetchall()
            
        except Error as e:
            logger.error(f"Get pending verifications error: {e}")
            return []
        finally:
            cursor.close()
            conn.close()
    
    def get_verification(self, verification_id: int) -> Optional[Dict]:
        """Get verification by ID"""
        conn = self.get_connection()
        cursor = conn.cursor(dictionary=True)
        
        try:
            cursor.execute("""
                SELECT pv.*, u.username
                FROM payment_verifications pv
                LEFT JOIN users u ON pv.user_id = u.user_id
                WHERE pv.id = %s
            """, (verification_id,))
            
            return cursor.fetchone()
            
        except Error as e:
            logger.error(f"Get verification error: {e}")
            return None
        finally:
            cursor.close()
            conn.close()
    
    def get_verification_status(self, verification_id: int, user_id: int) -> Optional[Dict]:
        """Get verification status"""
        conn = self.get_connection()
        cursor = conn.cursor(dictionary=True)
        
        try:
            cursor.execute("""
                SELECT 
                    id, user_id, subscription_tier as tier, amount, 
                    status, submitted_at, verified_at, admin_notes as notes
                FROM payment_verifications 
                WHERE id = %s AND user_id = %s
            """, (verification_id, user_id))
            
            return cursor.fetchone()
            
        except Error as e:
            logger.error(f"Get verification status error: {e}")
            return None
        finally:
            cursor.close()
            conn.close()
    
    def verify_payment(self, verification_id: int, admin_id: int, 
                      approved: bool, notes: str = None) -> bool:
        """Verify payment (approve/reject)"""
        conn = self.get_connection()
        cursor = conn.cursor(dictionary=True)
        
        try:
            cursor.execute("""
                SELECT user_id, subscription_tier, amount
                FROM payment_verifications 
                WHERE id = %s
            """, (verification_id,))
            
            row = cursor.fetchone()
            if not row:
                return False
            
            user_id = row['user_id']
            tier = row['subscription_tier']
            
            status = 'approved' if approved else 'rejected'
            cursor.execute("""
                UPDATE payment_verifications 
                SET status = %s, verified_at = NOW(), 
                    verified_by = %s, admin_notes = %s
                WHERE id = %s
            """, (status, admin_id, notes, verification_id))
            
            if approved:
                tier_durations = {
                    'basic_weekly': 7,
                    'basic_monthly': 30,
                    'premium_weekly': 7,
                    'premium_monthly': 30
                }
                duration = tier_durations.get(tier, 30)
                self.update_subscription(user_id, tier, duration)
            
            conn.commit()
            logger.info(f"✅ Payment {'approved' if approved else 'rejected'}: {verification_id}")
            return True
            
        except Error as e:
            logger.error(f"Verify payment error: {e}")
            conn.rollback()
            return False
        finally:
            cursor.close()
            conn.close()
    
    # ========================================================================
    # STATISTICS & ANALYTICS - ALL MISSING METHODS
    # ========================================================================
    
    def get_admin_ids(self) -> List[int]:
        """Get list of admin user IDs"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("SELECT user_id FROM users WHERE is_admin = 1")
            return [row[0] for row in cursor.fetchall()]
        except Error as e:
            logger.error(f"Get admin IDs error: {e}")
            return []
        finally:
            cursor.close()
            conn.close()
    
    def get_total_users(self) -> int:
        """Get total number of users"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("SELECT COUNT(*) FROM users")
            result = cursor.fetchone()
            return result[0] if result else 0
        except Error as e:
            logger.error(f"Get total users error: {e}")
            return 0
        finally:
            cursor.close()
            conn.close()
    
    def get_active_users_7d(self) -> int:
        """Get users active in last 7 days - MISSING METHOD"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                SELECT COUNT(DISTINCT user_id) 
                FROM analysis_logs 
                WHERE created_at >= DATE_SUB(NOW(), INTERVAL 7 DAY)
            """)
            result = cursor.fetchone()
            return result[0] if result else 0
        except Error as e:
            logger.error(f"Get active users error: {e}")
            return 0
        finally:
            cursor.close()
            conn.close()
    
    def get_active_users(self, days: int) -> int:
        """Get users active in last N days - MISSING METHOD"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                SELECT COUNT(DISTINCT user_id) 
                FROM analysis_logs 
                WHERE created_at >= DATE_SUB(NOW(), INTERVAL %s DAY)
            """, (days,))
            result = cursor.fetchone()
            return result[0] if result else 0
        except Error as e:
            logger.error(f"Get active users error: {e}")
            return 0
        finally:
            cursor.close()
            conn.close()
    
    def get_analyses_today(self) -> int:
        """Get analyses today - MISSING METHOD"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                SELECT COUNT(*) 
                FROM analysis_logs 
                WHERE DATE(created_at) = CURDATE()
            """)
            result = cursor.fetchone()
            return result[0] if result else 0
        except Error as e:
            logger.error(f"Get analyses today error: {e}")
            return 0
        finally:
            cursor.close()
            conn.close()
    
    def get_today_analyses(self) -> int:
        """Alias for get_analyses_today"""
        return self.get_analyses_today()
    
    def get_new_users_today(self) -> int:
        """Get new users today - MISSING METHOD"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                SELECT COUNT(*) 
                FROM users 
                WHERE DATE(created_at) = CURDATE()
            """)
            result = cursor.fetchone()
            return result[0] if result else 0
        except Error as e:
            logger.error(f"Get new users today error: {e}")
            return 0
        finally:
            cursor.close()
            conn.close()
    
    def get_today_registrations(self) -> int:
        """Alias for get_new_users_today"""
        return self.get_new_users_today()
    
    def get_users_by_tier(self) -> Dict:
        """Get users by subscription tier - MISSING METHOD"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                SELECT subscription_tier, COUNT(*) as count 
                FROM users 
                GROUP BY subscription_tier
            """)
            
            results = cursor.fetchall()
            
            tier_counts = {
                'free': 0,
                'basic_weekly': 0,
                'basic_monthly': 0,
                'premium_weekly': 0,
                'premium_monthly': 0
            }
            
            for row in results:
                tier = row[0]
                count = row[1]
                if tier in tier_counts:
                    tier_counts[tier] = count
            
            return tier_counts
        except Error as e:
            logger.error(f"Get users by tier error: {e}")
            return {
                'free': 0,
                'basic_weekly': 0,
                'basic_monthly': 0,
                'premium_weekly': 0,
                'premium_monthly': 0
            }
        finally:
            cursor.close()
            conn.close()
    
    def get_revenue_stats(self) -> Dict:
        """Get revenue statistics - MISSING METHOD"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            # Get active subscriptions
            cursor.execute("""
                SELECT subscription_tier, COUNT(*) as count
                FROM users
                WHERE subscription_tier != 'free' 
                AND (subscription_expires_at IS NULL OR subscription_expires_at > NOW())
                GROUP BY subscription_tier
            """)
            
            active_subs = cursor.fetchall()
            
            # Tier pricing
            tier_prices = {
                'basic_weekly': 5,
                'basic_monthly': 20,
                'premium_weekly': 10,
                'premium_monthly': 40
            }
            
            # Calculate MRR
            mrr = 0
            total_active = 0
            for tier, count in active_subs:
                total_active += count
                if tier in tier_prices:
                    price = tier_prices[tier]
                    if 'weekly' in tier:
                        monthly_revenue = (price * 4.33) * count
                    else:
                        monthly_revenue = price * count
                    mrr += monthly_revenue
            
            # This month's revenue
            cursor.execute("""
                SELECT COALESCE(SUM(amount), 0)
                FROM payment_verifications 
                WHERE status = 'approved' 
                AND YEAR(verified_at) = YEAR(NOW())
                AND MONTH(verified_at) = MONTH(NOW())
            """)
            month_revenue = cursor.fetchone()[0]
            
            # All-time revenue
            cursor.execute("""
                SELECT COALESCE(SUM(amount), 0)
                FROM payment_verifications 
                WHERE status = 'approved'
            """)
            total_revenue = cursor.fetchone()[0]
            
            return {
                'mrr': float(mrr),
                'this_month': float(month_revenue),
                'month_revenue': float(month_revenue),
                'all_time': float(total_revenue),
                'total_revenue': float(total_revenue),
                'active_subscriptions': total_active
            }
        except Error as e:
            logger.error(f"Get revenue stats error: {e}")
            return {
                'mrr': 0.0,
                'this_month': 0.0,
                'month_revenue': 0.0,
                'all_time': 0.0,
                'total_revenue': 0.0,
                'active_subscriptions': 0
            }
        finally:
            cursor.close()
            conn.close()
    
    def get_admin_dashboard_stats(self) -> Dict:
        """Get all stats for admin dashboard - MISSING METHOD"""
        return {
            'total_users': self.get_total_users(),
            'active_7d': self.get_active_users_7d(),
            'analyses_today': self.get_analyses_today(),
            'new_users_today': self.get_new_users_today(),
            'users_by_tier': self.get_users_by_tier(),
            'active_subs': self.get_revenue_stats()['active_subscriptions'],
            'revenue': self.get_revenue_stats()
        }
    
    def get_admin_stats(self) -> Dict:
        """Get comprehensive admin statistics"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            # Total users
            cursor.execute("SELECT COUNT(*) FROM users")
            total_users = cursor.fetchone()[0]
            
            # Paid users
            cursor.execute("""
                SELECT COUNT(*) FROM users 
                WHERE subscription_tier != 'free' 
                AND (subscription_expires_at IS NULL OR subscription_expires_at > NOW())
            """)
            paid_users = cursor.fetchone()[0]
            
            # Active today
            cursor.execute("""
                SELECT COUNT(DISTINCT user_id) 
                FROM analysis_logs 
                WHERE DATE(created_at) = CURDATE()
            """)
            active_today = cursor.fetchone()[0]
            
            revenue = self.get_revenue_stats()
            
            return {
                'total_users': total_users,
                'paid_users': paid_users,
                'active_today': active_today,
                'free_users': total_users - paid_users,
                'basic_users': 0,
                'premium_users': paid_users,
                'monthly_revenue': revenue['mrr'],
                'total_revenue': revenue['total_revenue'],
                'analyses_today': self.get_analyses_today(),
                'total_analyses': 0
            }
            
        except Error as e:
            logger.error(f"Get admin stats error: {e}")
            return {
                'total_users': 0,
                'paid_users': 0,
                'active_today': 0,
                'free_users': 0,
                'basic_users': 0,
                'premium_users': 0,
                'monthly_revenue': 0.0,
                'total_revenue': 0.0,
                'analyses_today': 0,
                'total_analyses': 0
            }
        finally:
            cursor.close()
            conn.close()
    
    # ========================================================================
    # LOGGING & ACTIONS
    # ========================================================================
    
    def log_admin_action(self, admin_id: int, action_type: str,
                        target_user_id: int = None, details: str = None):
        """Log admin action"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                INSERT INTO admin_actions (admin_id, action_type, target_user_id, details)
                VALUES (%s, %s, %s, %s)
            """, (admin_id, action_type, target_user_id, details))
            
            conn.commit()
            
        except Error as e:
            logger.error(f"Log admin action error: {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    
    def log_analysis(self, user_id: int, address: str, chain: str,
                    result: Dict, address_type: str = 'unknown'):
        """Log analysis for analytics"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                INSERT INTO analysis_logs
                (user_id, address, address_type, chain, success, result_data)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (
                user_id,
                address,
                address_type,
                chain,
                result.get('success', True),
                json.dumps(result)
            ))
            
            conn.commit()
        except Error as e:
            logger.error(f"Log analysis error: {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    
    def log_broadcast(self, message: str, admin_id: int, 
                     target_tier: str, total_users: int) -> int:
        """Log broadcast message - MISSING METHOD"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                INSERT INTO broadcast_messages
                (message, sent_by, target_tier, total_users)
                VALUES (%s, %s, %s, %s)
            """, (message, admin_id, target_tier, total_users))
            
            broadcast_id = cursor.lastrowid
            conn.commit()
            return broadcast_id
        except Error as e:
            logger.error(f"Log broadcast error: {e}")
            conn.rollback()
            return 0
        finally:
            cursor.close()
            conn.close()
    
    def update_broadcast_stats(self, broadcast_id: int, 
                              successful: int, failed: int):
        """Update broadcast statistics"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            status = 'completed' if failed == 0 else 'partial'
            
            cursor.execute("""
                UPDATE broadcast_messages 
                SET successful = %s, failed = %s, status = %s
                WHERE id = %s
            """, (successful, failed, status, broadcast_id))
            
            conn.commit()
        except Error as e:
            logger.error(f"Update broadcast stats error: {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    
    def get_user_stats(self, user_id: int) -> Dict:
        """Get user statistics - MISSING METHOD"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            # Total analyses
            cursor.execute("""
                SELECT COUNT(*) FROM analysis_logs WHERE user_id = %s
            """, (user_id,))
            total_analyses = cursor.fetchone()[0]
            
            # Daily analyses
            cursor.execute("""
                SELECT daily_analyses FROM users WHERE user_id = %s
            """, (user_id,))
            daily_analyses = cursor.fetchone()[0]
            
            # Tracked wallets
            cursor.execute("""
                SELECT COUNT(*) FROM tracked_wallets
                WHERE user_id = %s AND is_active = 1
            """, (user_id,))
            wallets_tracked = cursor.fetchone()[0]
            
            return {
                'total_analyses': total_analyses,
                'daily_analyses': daily_analyses,
                'wallets_tracked': wallets_tracked,
                'successful_analyses': total_analyses,
                'batch_today': 0
            }
        except Error as e:
            logger.error(f"Get user stats error: {e}")
            return {
                'total_analyses': 0,
                'daily_analyses': 0,
                'wallets_tracked': 0,
                'successful_analyses': 0,
                'batch_today': 0
            }
        finally:
            cursor.close()
            conn.close()
    
    # ========================================================================
    # REMAINING METHODS FROM ORIGINAL (keeping all existing functionality)
    # ========================================================================
    
    def add_tracked_wallet(self, user_id: int, wallet_address: str,
                          chain: str, nickname: Optional[str] = None) -> bool:
        """Add wallet to user's tracking list"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                INSERT INTO tracked_wallets
                (user_id, wallet_address, chain, nickname)
                VALUES (%s, %s, %s, %s)
            """, (user_id, wallet_address, chain, nickname))
            
            conn.commit()
            logger.info(f"✅ Added tracked wallet for user {user_id}")
            return True
        except Error as e:
            if e.errno == 1062:
                logger.warning(f"Wallet already tracked by user {user_id}")
                return False
            logger.error(f"Add tracked wallet error: {e}")
            conn.rollback()
            return False
        finally:
            cursor.close()
            conn.close()
    
    def get_tracked_wallets(self, user_id: int) -> List[Dict]:
        """Get all tracked wallets for user"""
        conn = self.get_connection()
        cursor = conn.cursor(dictionary=True)
        
        try:
            cursor.execute("""
                SELECT id, wallet_address, chain, nickname, added_at, last_checked
                FROM tracked_wallets
                WHERE user_id = %s AND is_active = 1
                ORDER BY added_at DESC
            """, (user_id,))
            
            return cursor.fetchall()
        except Error as e:
            logger.error(f"Get tracked wallets error: {e}")
            return []
        finally:
            cursor.close()
            conn.close()
    
    def remove_tracked_wallet(self, user_id: int, wallet_id: int) -> bool:
        """Remove wallet from tracking"""
        conn = self.get_connection()
        cursor = conn.cursor()
        
        try:
            cursor.execute("""
                UPDATE tracked_wallets
                SET is_active = 0
                WHERE id = %s AND user_id = %s
            """, (wallet_id, user_id))
            
            conn.commit()
            return cursor.rowcount > 0
        except Error as e:
            logger.error(f"Remove tracked wallet error: {e}")
            conn.rollback()
            return False
        finally:
            cursor.close()
            conn.close()
    
    def close(self):
        """Close connection pool"""
        try:
            self.connection_pool = None
            logger.info("✅ MySQL connection pool closed")
        except Exception as e:
            logger.error(f"Close pool error: {e}")