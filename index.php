<?php
// Cho phép CORS nếu bạn muốn gọi từ trình duyệt (tùy chọn)
header("Access-Control-Allow-Origin: *");
header("Access-Control-Allow-Methods: POST");
header("Access-Control-Allow-Headers: Content-Type");
header('Content-Type: application/json');

// Chỉ nhận phương thức POST gửi đến proxy
if ($_SERVER['REQUEST_METHOD'] !== 'POST') {
    http_response_code(405);
    echo json_encode(["error" => "Chỉ hỗ trợ phương thức POST để gọi Proxy"]);
    exit;
}

// Đọc nội dung JSON từ Body
$requestBody = file_get_contents('php://input');
$data = json_decode($requestBody, true);

// Kiểm tra xem đã truyền URL chưa
if (!$data || empty($data['url'])) {
    http_response_code(400);
    echo json_encode(["error" => "Thiếu tham số 'url' trong body"]);
    exit;
}

$targetUrl = $data['url'];
$method = strtoupper($data['method'] ?? 'GET'); // Mặc định là GET nếu không truyền
$jsonPayload = isset($data['json']) ? json_encode($data['json']) : null;

// Khởi tạo cURL để gọi tới hệ thống đích (ví dụ: vbpl.vn)
$ch = curl_init($targetUrl);
curl_setopt($ch, CURLOPT_RETURNTRANSFER, true);
curl_setopt($ch, CURLOPT_CUSTOMREQUEST, $method);

// Giả lập Headers như một trình duyệt thật để tránh bị chặn
$headers = [
    'Accept: application/json',
    'User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
];

// Nếu là POST và có data JSON, cấu hình thêm payload
if ($method === 'POST' && $jsonPayload) {
    curl_setopt($ch, CURLOPT_POSTFIELDS, $jsonPayload);
    $headers[] = 'Content-Type: application/json';
    $headers[] = 'Content-Length: ' . strlen($jsonPayload);
}

curl_setopt($ch, CURLOPT_HTTPHEADER, $headers);

// Timeout 15 giây để không làm treo Hosting nếu server đích phản hồi chậm
curl_setopt($ch, CURLOPT_TIMEOUT, 15);

// Thực thi lệnh gọi
$response = curl_exec($ch);
$httpCode = curl_getinfo($ch, CURLINFO_HTTP_CODE);
$error = curl_error($ch);
curl_close($ch);

// Xử lý lỗi nếu kết nối thất bại
if ($error) {
    http_response_code(500);
    echo json_encode(["error" => "Lỗi kết nối từ Proxy: " . $error]);
    exit;
}

// Trả về đúng HTTP Code và nội dung từ server đích
http_response_code($httpCode);
echo $response;
?>