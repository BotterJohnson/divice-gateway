<?php
namespace fast {
class Http {
 static $mode;
 static $task;
 public static function post($url,$data){
 if (substr($url,-6)==='/start')return self::$mode;
 self::$task=$data['task_id'];
 if(self::$mode==='early')\app\common\library\GatewayDelivery::finishUpgrade('m',self::$task);
 return self::$mode==='fail'?'{"code":0}':'{"code":"1"}';
 }
}
}
namespace {
// Only run in an isolated PHP container sharing the disposable MySQL network namespace.
if (PHP_SAPI !== 'cli' || getenv('SZLD_DISPOSABLE_DB') !== 'gateway_test') exit(2);
define('APP_PATH','/src/application/');
define('RUNTIME_PATH','/tmp/runtime/');
require '/src/thinkphp/base.php';
require '/src/application/common/library/GatewayDelivery.php';
use think\Db;
use app\common\library\GatewayDelivery as G;
use fast\Http;
think\Config::set('database',array_merge(require '/src/application/database.php',['hostname'=>'127.0.0.1','hostport'=>3306,'database'=>'gateway_test','username'=>'root','password'=>'','prefix'=>'']));
function date_rand_no(){return uniqid();}
foreach(['User','MoneyLog','DeviceOrder'] as $class)require "/src/application/common/model/$class.php";
function check($condition,$name){if(!$condition)throw new Exception($name);echo $name," OK\n";}
try {
foreach(['device','device_order','gateway_delivery','station_meal','user'] as $t)Db::execute("DROP TABLE IF EXISTS $t");
Db::execute("CREATE TABLE device(id int primary key,macno varchar(32),is_update int,last_time int,heart_status int,run_status int,order_end_time int) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
Db::execute("CREATE TABLE device_order(id int primary key,mac_no varchar(32),order_status int,meal_id int,meal_time int,user_id int,start_time int,end_time int,end_desc varchar(100)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
Db::execute("CREATE TABLE gateway_delivery(event_key varchar(191) primary key,token varchar(64),created_at bigint) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
Db::execute("CREATE TABLE station_meal(id int primary key,type int) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
Db::execute("CREATE TABLE user(id int primary key,meal_time int) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
Db::execute("INSERT INTO device VALUES(1,'m',0,0,0,0,0)");
Db::execute("INSERT INTO device_order VALUES(1,'m',1,1,30,1,0,0,'')");
Db::execute("INSERT INTO station_meal VALUES(1,1)");
Db::execute("INSERT INTO user VALUES(1,90)");
Db::execute("ALTER TABLE device ADD total_use INT DEFAULT 0");
Db::execute("ALTER TABLE user ADD money DECIMAL(10,2) DEFAULT 100, ADD updatetime INT");
Db::execute("DROP TABLE IF EXISTS user_money_log");
Db::execute("CREATE TABLE user_money_log(id int auto_increment primary key, type int,user_id int,money decimal(10,2), `before` decimal(10,2), `after` decimal(10,2),memo varchar(100),user_type int,orderno varchar(30),logno varchar(64),createtime int) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
Db::execute("ALTER TABLE device_order ADD order_type int default 20, ADD order_no varchar(32), ADD order_price decimal(10,2) default 5, ADD pay_price decimal(10,2) default 0, ADD pay_time int, ADD pay_tradeno varchar(32)");
$_SERVER['HTTP_X_GATEWAY_EVENT_ID']='start1';
$event=['data'=>['macno'=>'m','sysnum'=>1,'mactype'=>'start','status'=>0]];
G::trade('start',$event);G::trade('start',$event);
check(Db::name('user')->value('meal_time')==60,'once');
$_SERVER['HTTP_X_GATEWAY_EVENT_ID']='stop1';
$stop=['data'=>['macno'=>'m','sysnum'=>1,'mactype'=>'stop','stop_type'=>'A1']];
G::trade('stop',$stop);G::trade('stop',$stop);
$_SERVER['HTTP_X_GATEWAY_EVENT_ID']='start1';
G::trade('start',$event);
check(Db::name('device')->value('run_status')==0,'stop');
Db::name('device_order')->insert(['id'=>6,'mac_no'=>'m','order_status'=>1,'start_time'=>0,'end_time'=>0,'meal_time'=>10,'meal_id'=>1,'user_id'=>1]);
$stop['data']['sysnum']=$event['data']['sysnum']=6;
$_SERVER['HTTP_X_GATEWAY_CREATED_MS']='200';
$_SERVER['HTTP_X_GATEWAY_EVENT_ID']='stop6';
G::trade('stop',$stop);
$_SERVER['HTTP_X_GATEWAY_CREATED_MS']='100';
$_SERVER['HTTP_X_GATEWAY_EVENT_ID']='start6';
G::trade('start',$event);
check(Db::name('device')->value('run_status')==0&&Db::name('user')->value('meal_time')==50,'stop before start');
foreach(['early','fail','busy'] as $mode){
Http::$mode=$mode;G::submitUpgrade(['macno'=>'m']);
check(Db::name('device')->value('is_update')==($mode==='busy'?1:0),$mode);
}
$token=Http::$task;
G::submitUpgrade(['macno'=>'m']);
G::finishUpgrade('m','old');
check($token===Http::$task&&Db::name('device')->value('is_update')==1,'stale');
G::finishUpgrade('m',$token);
check(Db::name('device')->value('is_update')==0,'finish');
foreach([2=>'{"code":0}',3=>'{"code":"invalid"}',4=>false,5=>'{"code":"1"}'] as $id=>$result){
 Db::name('device_order')->insert(['id'=>$id,'order_no'=>'o'.$id,'user_id'=>1,'order_status'=>0,'mac_no'=>'m','start_time'=>0,'end_time'=>0,'meal_time'=>10]);
 Http::$mode=$result;
 (new \app\common\model\DeviceOrder())->payOK('o'.$id);
 check(Db::name('user')->value('money')==100-5*($id-2),'balance '.$id);
 check(Db::name('device_order')->where('id',$id)->value('order_status')==($id===5?1:($id===2?4:3)),'status '.$id);
}
check(Db::name('user_money_log')->where('type',3)->count()==1,'single refund');
$event['data']['sysnum']=4;
$_SERVER['HTTP_X_GATEWAY_EVENT_ID']='late-start4';
G::trade('start',$event);
check(Db::name('device_order')->where('id',4)->value('order_status')==1,'late success');
Db::name('device_order')->insert(['id'=>7,'order_no'=>'o7','user_id'=>1,'order_status'=>0,'mac_no'=>'m','start_time'=>0,'end_time'=>0,'meal_time'=>10,'pay_price'=>3]);
Http::$mode='{"code":"0"}';
(new \app\common\model\DeviceOrder())->payOK('o7',null,['trade_no'=>'test']);
$mixed=\app\common\model\DeviceOrder::get(7);
check($mixed->order_status==3 && Db::name('user')->value('money')==85,'external pending');
$refund=new ReflectionMethod($mixed,'refundBalanceOnce');
$refund->setAccessible(true);
$refund->invoke(null,$mixed,'manual');
check(Db::name('user')->value('money')==85 && Db::name('user_money_log')->where('type',3)->count()==2,'manual refund replay');
} catch(Throwable $e){echo $e,PHP_EOL;exit(1);}
}
